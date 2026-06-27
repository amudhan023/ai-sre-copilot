"""
seed_data.py
------------
Seeds the vector store with historical incidents and runbooks so the
RunbookAgent and RCA Agent have a knowledge base to query via RAG.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

# Add project root to path when running as a script
sys.path.insert(0, str(Path(__file__).parent.parent))

from langchain_core.documents import Document

HISTORICAL_INCIDENTS = [
    Document(
        page_content="""
Incident: Payment Service Database Connection Pool Exhaustion
Date: 2024-11-15
Severity: HIGH
Service: payment-service

Summary:
After deploying v2.1.0, the payment service began exhausting database connections
within 10 minutes. Root cause was a new batch processing feature that opened 100x
more connections per request than the previous implementation. The connection pool
(max_size=10) was saturated, causing p99 latency to climb to 3200ms and error rate
to reach 34%.

Root Cause:
The new batch_insert() function introduced in v2.1.0 opened a separate DB connection
per batch item rather than reusing a single transaction connection.

Resolution:
1. Immediate: Rolled back to v2.0.9
2. Long-term: Refactored batch_insert() to use a single connection context manager
3. Added connection pool monitoring alert (threshold: 80% utilization)

MTTR: 47 minutes
Impact: 12,000 failed transactions, $45K revenue impact
        """.strip(),
        metadata={
            "type": "historical_incident",
            "service": "payment-service",
            "severity": "high",
            "category": "database",
            "date": "2024-11-15",
        },
    ),
    Document(
        page_content="""
Incident: Auth Service Memory Leak Causing OOMKilled Pods
Date: 2024-10-08
Severity: CRITICAL
Service: auth-service

Summary:
The auth-service pods began OOMKilling after 6 hours of uptime. Memory usage grew
steadily from 256MB to 2GB. Root cause was a JWT token cache with no TTL or eviction
policy, accumulating tokens indefinitely.

Root Cause:
A new feature caching decoded JWT tokens used a plain dict without size limits or TTL.
Tokens accumulated until the pod's memory limit was reached.

Resolution:
1. Immediate: Increased memory limits to 4GB and restarted pods
2. Short-term: Replaced raw dict with LRU cache (maxsize=10000, ttl=3600s)
3. Added memory utilization alert (threshold: 85% of limit)
4. Added heap profiling to staging CI

MTTR: 2 hours 15 minutes
Impact: 3 pod restarts, ~8 minutes of auth service unavailability
        """.strip(),
        metadata={
            "type": "historical_incident",
            "service": "auth-service",
            "severity": "critical",
            "category": "memory",
            "date": "2024-10-08",
        },
    ),
    Document(
        page_content="""
Incident: Cascading Failure from Order Service Timeout
Date: 2024-09-20
Severity: CRITICAL
Service: order-service, payment-service, inventory-service

Summary:
A slow database query in order-service caused timeouts that cascaded to payment-service
and inventory-service. The order-service was holding DB connections for 45+ seconds
on a missing index, exhausting the connection pool. Downstream services waiting on
order-service timed out and began failing their own health checks.

Root Cause:
A migration added a new column to the orders table but omitted the required index.
Full table scans on a 50M-row table caused queries to take 45s instead of <10ms.

Resolution:
1. Immediate: Added index CONCURRENTLY (did not lock table)
2. Added query timeout of 5s at application layer
3. Added circuit breaker between order-service and downstream services

MTTR: 1 hour 30 minutes
Impact: Full checkout flow down for 1.5 hours, 85K failed orders
        """.strip(),
        metadata={
            "type": "historical_incident",
            "service": "order-service",
            "severity": "critical",
            "category": "database,cascading",
            "date": "2024-09-20",
        },
    ),
    Document(
        page_content="""
Incident: Deployment Rollback — Notification Service Config Error
Date: 2024-08-05
Severity: HIGH
Service: notification-service

Summary:
A deployment of notification-service v3.2.0 introduced a misconfigured SMTP
connection string, causing all email notifications to fail silently. The issue
was only detected 2 hours later when users reported not receiving order confirmations.

Root Cause:
The SMTP_HOST environment variable was accidentally set to the staging SMTP server
in the production Helm chart. The service started without error but all emails
were routed to the wrong server which rejected them.

Resolution:
1. Immediate: Rolled back to v3.1.9 via helm rollback
2. Fixed SMTP_HOST in production Helm values
3. Added integration test that sends a test email on deployment
4. Added alert on email delivery failure rate > 1%

MTTR: 2 hours 5 minutes (detection delay: 2 hours)
Impact: 34,000 undelivered order confirmation emails
        """.strip(),
        metadata={
            "type": "historical_incident",
            "service": "notification-service",
            "severity": "high",
            "category": "configuration,deployment",
            "date": "2024-08-05",
        },
    ),
    Document(
        page_content="""
Incident: API Gateway Rate Limiter Redis Dependency Failure
Date: 2024-07-12
Severity: MEDIUM
Service: api-gateway

Summary:
The Redis instance used by the API gateway's rate limiter became unavailable
for 8 minutes due to a network partition. During this time, the gateway's
rate limiter fail-closed, blocking ALL requests instead of failing open.

Root Cause:
The circuit breaker for the Redis rate limiter was configured with fail-closed
behavior. When Redis was unreachable, the gateway rejected requests with 429s
even though no actual rate limits were being hit.

Resolution:
1. Changed rate limiter to fail-open (allow requests when Redis unavailable)
2. Added Redis replica for rate limiter with automatic failover
3. Added alert for Redis unavailability duration > 30 seconds

MTTR: 15 minutes
Impact: 100% API requests blocked for 8 minutes during Redis outage
        """.strip(),
        metadata={
            "type": "historical_incident",
            "service": "api-gateway",
            "severity": "medium",
            "category": "redis,rate-limiting",
            "date": "2024-07-12",
        },
    ),
]

RUNBOOKS = [
    Document(
        page_content="""
Runbook: High Latency Investigation
Category: Performance
Applies to: All services

Trigger Conditions:
- p99 latency > 500ms for more than 2 minutes
- p50 latency > 200ms for more than 5 minutes

Investigation Steps:
1. Check Grafana dashboard for the affected service (latency, error rate, traffic)
2. Identify which endpoints are slow: kubectl logs -l app=<service> | grep "slow"
3. Check upstream dependencies: trace spans in Jaeger to find bottleneck service
4. Check database: SHOW PROCESSLIST; look for long-running queries
5. Check connection pool utilization: metrics dashboard > db_connections_active
6. Check for recent deployments: kubectl rollout history deployment/<service>
7. Check resource limits: kubectl describe pod <pod-name> | grep -A5 Limits

Common Causes:
- Database query without index (check EXPLAIN ANALYZE)
- Connection pool exhaustion (increase pool size or fix connection leak)
- N+1 query pattern in new code
- Downstream service degradation (use circuit breaker)
- Memory pressure causing GC pauses

Remediation:
- If deployment caused it: kubectl rollout undo deployment/<service>
- If DB query: add index CONCURRENTLY or optimize query
- If pool exhaustion: kubectl set env deployment/<service> DB_POOL_SIZE=20
        """.strip(),
        metadata={
            "type": "runbook",
            "category": "performance",
            "service": "all",
            "title": "High Latency Investigation",
        },
    ),
    Document(
        page_content="""
Runbook: Database Connection Pool Issues
Category: Database
Applies to: Any service using PostgreSQL

Trigger Conditions:
- Alert: DatabaseConnectionPoolExhausted
- Error logs: "connection pool timeout", "too many connections", "pool exhausted"

Immediate Actions:
1. Check current connections: SELECT count(*) FROM pg_stat_activity WHERE state='active';
2. Check who's holding connections: SELECT pid, usename, application_name, query FROM pg_stat_activity;
3. Kill stuck connections if needed: SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE state='idle' AND query_start < NOW() - INTERVAL '10 minutes';

Investigation:
1. Check connection pool metrics on Grafana: db_pool_checked_out / db_pool_size
2. Check for connection leaks: look for connections in 'idle' state for >5 minutes
3. Check recent code changes: did any new code fail to close connections?
4. Check for long-running transactions: SELECT * FROM pg_stat_activity WHERE state='idle in transaction';

Remediation:
- Temporary: Restart affected application pods to release connections
  kubectl rollout restart deployment/<service-name>
- Connection leak: identify and fix code not closing connections
- Pool exhaustion: increase pool size (DB_POOL_SIZE env var)
- Long-running transactions: add statement_timeout at application level

Prevention:
- Always use context managers for DB connections
- Set connection_timeout and pool_timeout in SQLAlchemy
- Monitor pool utilization, alert at 80%
        """.strip(),
        metadata={
            "type": "runbook",
            "category": "database",
            "service": "all",
            "title": "Database Connection Pool Issues",
        },
    ),
    Document(
        page_content="""
Runbook: Memory Leak Investigation
Category: Performance
Applies to: All services

Trigger Conditions:
- Alert: HighMemoryUsage (>85% of limit for 5 minutes)
- Pod OOMKilled events in Kubernetes
- Steadily growing memory metric without spikes

Investigation Steps:
1. Check memory trend: kubectl top pods -n production | grep <service>
2. Check OOM events: kubectl describe pod <pod> | grep -A5 OOMKilled
3. Take heap dump if Python service: kubectl exec <pod> -- python -c "import tracemalloc; ..."
4. Check for large in-memory caches without eviction
5. Check for circular references or objects not being garbage collected
6. Look for recent code changes that introduced caches or large data structures

Common Causes:
- Cache without TTL or size limit
- Accumulating event listeners
- Large pandas DataFrames held in memory
- Response objects not being released

Immediate Remediation:
- Restart affected pods: kubectl rollout restart deployment/<service>
- Increase memory limits temporarily: kubectl set resources deployment/<service> --limits=memory=4Gi

Long-term Remediation:
- Add TTL and maxsize to all in-memory caches
- Add memory profiling in staging (tracemalloc, memory_profiler)
- Set up memory limit alerts at 70% and 85%
        """.strip(),
        metadata={
            "type": "runbook",
            "category": "memory",
            "service": "all",
            "title": "Memory Leak Investigation",
        },
    ),
    Document(
        page_content="""
Runbook: Deployment Rollback Procedure
Category: Deployment
Applies to: All Kubernetes services

When to Rollback:
- Error rate increased > 5% within 10 minutes of deployment
- p99 latency increased > 2x within 10 minutes
- New deployment caused service unavailability
- Critical bug discovered in new version

Rollback Steps:
1. Identify the deployment:
   kubectl rollout history deployment/<service-name> -n production

2. Immediate rollback to previous version:
   kubectl rollout undo deployment/<service-name> -n production

3. Verify rollback succeeded:
   kubectl rollout status deployment/<service-name> -n production

4. Confirm metrics stabilized:
   - Check Grafana dashboard for error rate and latency
   - Wait 5 minutes to confirm metrics are back to baseline

5. If metrics don't recover after rollback:
   - The issue may be in data/database changes, not just code
   - Engage database team for potential data migration rollback

6. Create incident ticket in Jira with:
   - What was deployed
   - What went wrong
   - Time of deploy and rollback

Post-Rollback:
- Notify team in #incidents Slack channel
- Do NOT re-deploy the failed version without fixing the root cause
- Run the full test suite against the fix before re-deploying
        """.strip(),
        metadata={
            "type": "runbook",
            "category": "deployment",
            "service": "all",
            "title": "Deployment Rollback Procedure",
        },
    ),
    Document(
        page_content="""
Runbook: Pod CrashLoopBackOff Investigation
Category: Kubernetes
Applies to: All services on Kubernetes

Trigger Conditions:
- kubectl get pods shows STATUS=CrashLoopBackOff
- Alert: PodCrashLoopBackOff

Investigation Steps:
1. Get pod status:
   kubectl get pods -n production | grep CrashLoop

2. Check pod logs (including previous crashed instance):
   kubectl logs <pod-name> -n production --previous

3. Check events:
   kubectl describe pod <pod-name> -n production | grep -A20 Events

4. Common causes to check:
   a. OOMKilled: check memory limits vs usage
   b. Liveness probe failing: check /health endpoint response
   c. Missing environment variables: kubectl exec <pod> -- env | grep REQUIRED_VAR
   d. Config map or secret not mounted: kubectl describe pod | grep Mounts
   e. Application startup error: check logs for stack trace

Remediation by Cause:
- OOMKilled: kubectl set resources deployment/<svc> --limits=memory=2Gi
- Missing env var: kubectl set env deployment/<svc> VAR_NAME=value
- Liveness probe: kubectl patch deployment/<svc> --patch '{"spec":{"template":{"spec":{"containers":[{"name":"<svc>","livenessProbe":{"initialDelaySeconds":60}}]}}}}'
- Application crash: fix the bug and redeploy, or rollback

Escalation:
- If crash loop continues after 3 remediation attempts, page on-call SRE lead
- If data corruption suspected, engage database team before restarting
        """.strip(),
        metadata={
            "type": "runbook",
            "category": "kubernetes",
            "service": "all",
            "title": "Pod CrashLoopBackOff Investigation",
        },
    ),
]


async def seed(vector_store_type: str = "chroma") -> None:
    print("\n" + "=" * 60)
    print("  AI SRE Copilot — Vector Store Seeder")
    print("=" * 60 + "\n")

    from src.config.settings import get_settings
    from src.storage.vector_store import get_vector_store

    settings = get_settings()
    store = get_vector_store(settings)

    print(f"[1/2] Seeding {len(HISTORICAL_INCIDENTS)} historical incidents...")
    await store.add_documents(HISTORICAL_INCIDENTS)
    for doc in HISTORICAL_INCIDENTS:
        title = doc.metadata.get("service", "unknown") + " / " + doc.metadata.get("category", "?")
        print(f"  [OK] {title}")

    print(f"\n[2/2] Seeding {len(RUNBOOKS)} runbooks...")
    await store.add_documents(RUNBOOKS)
    for doc in RUNBOOKS:
        print(f"  [OK] {doc.metadata.get('title', 'unknown')}")

    print(f"\n{'='*60}")
    print(f"  Seeded {len(HISTORICAL_INCIDENTS)} incidents + {len(RUNBOOKS)} runbooks")
    print(f"  Vector store type: {settings.vector_store.store_type}")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    asyncio.run(seed())

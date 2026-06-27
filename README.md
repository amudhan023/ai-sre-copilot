<div align="center">

# 🤖 AI SRE Copilot

**Production-grade AI agent for autonomous incident detection, root cause analysis, and intelligent remediation**

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![LangGraph](https://img.shields.io/badge/LangGraph-0.2-FF6B35?style=for-the-badge&logo=chainlink&logoColor=white)](https://langchain-ai.github.io/langgraph/)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-7.7-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![Apache Flink](https://img.shields.io/badge/Apache_Flink-1.19-E6526F?style=for-the-badge&logo=apacheflink&logoColor=white)](https://flink.apache.org)
[![OpenAI](https://img.shields.io/badge/OpenAI-GPT--4.1-412991?style=for-the-badge&logo=openai&logoColor=white)](https://openai.com)
[![LangSmith](https://img.shields.io/badge/LangSmith-Tracing-FF6B35?style=for-the-badge)](https://smith.langchain.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?style=for-the-badge&logo=postgresql&logoColor=white)](https://postgresql.org)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://docker.com)
[![License MIT](https://img.shields.io/badge/License-MIT-yellow?style=for-the-badge)](LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-Welcome-brightgreen?style=for-the-badge)](CONTRIBUTING.md)

<br/>

> *"An on-call SRE that never sleeps, never misses a signal, and investigates 10 incidents simultaneously."*

<br/>

[**Quick Start**](#22-quick-start-guide) · [**Architecture**](#6-high-level-architecture) · [**Agents**](#11-multi-agent-architecture) · [**Demo**](#23-demo-walkthrough) · [**Docs**](#8-project-directory-structure)

---

</div>

## 📋 Table of Contents

- [Project Overview](#3-project-overview)
- [Key Features](#4-key-features)
- [Technology Stack](#5-technology-stack)
- [High-Level Architecture](#6-high-level-architecture)
- [Low-Level Architecture](#7-low-level-architecture)
- [Project Directory Structure](#8-project-directory-structure)
- [End-to-End Request Flow](#9-end-to-end-request-flow)
- [LangGraph Workflow](#10-langgraph-workflow-state-machine)
- [Multi-Agent Architecture](#11-multi-agent-architecture)
- [Apache Flink Processing](#12-apache-flink-processing)
- [Kafka Design](#13-kafka-design)
- [RAG Pipeline](#14-rag-pipeline)
- [LangSmith Observability](#15-langsmith-observability)
- [Error Handling & Fault Tolerance](#16-error-handling--fault-tolerance)
- [Edge Cases](#17-edge-cases)
- [Design Decisions](#18-design-decisions)
- [Scalability](#19-scalability)
- [Security](#20-security)
- [Performance](#21-performance)
- [Quick Start Guide](#22-quick-start-guide)
- [Demo Walkthrough](#23-demo-walkthrough)
- [Future Improvements](#24-future-improvements)

---

## 3. Project Overview

### The Problem: Alert Fatigue and Manual Correlation

Modern distributed systems generate thousands of signals per second. A single production incident triggers:

- **Metric alerts** from Prometheus/Datadog (latency, error rate, saturation)
- **Log errors** flooding Elasticsearch or CloudWatch
- **Distributed trace anomalies** from Jaeger or Zipkin
- **Kubernetes events** (OOMKilled, CrashLoopBackOff, pending pods)
- **Deployment notifications** from CI/CD pipelines

An on-call engineer receives a PagerDuty alert at 3 AM with no context. They must manually:
1. Check dashboards across 5+ tools
2. Correlate timestamps across services
3. Recall whether a recent deployment might be involved
4. Search Confluence for relevant runbooks
5. Formulate a theory and test it
6. Write a post-mortem hours later

**Mean Time to Resolution (MTTR) averages 60–240 minutes** for complex incidents. The cognitive load, context-switching, and manual correlation are the bottleneck — not the engineer's skill.

### The Solution: Autonomous AI Investigation

AI SRE Copilot replaces the manual correlation phase with an autonomous reasoning pipeline. When an incident is detected, the system:

1. **Ingests** all operational signals in real-time via Kafka
2. **Correlates** events across services using Apache Flink (5-minute windows, event-time processing)
3. **Builds** enriched incident context automatically
4. **Deploys** 7 specialized AI agents simultaneously, each analyzing a specific signal type
5. **Reasons** using a LangGraph state machine with 14 nodes — the same investigative process a senior SRE follows
6. **Retrieves** similar historical incidents and runbooks via RAG (pgvector)
7. **Generates** a structured Root Cause Analysis with confidence scoring
8. **Proposes** a remediation plan and (optionally) requests human approval
9. **Notifies** Slack and creates a Jira ticket with full context

The entire pipeline runs in **under 3 minutes** for most incidents. The on-call engineer receives a Slack message with: *what happened, why it happened, what to do, and how confident the system is.*

### Production Use Cases

| Use Case | Traditional Approach | AI SRE Copilot |
|----------|---------------------|----------------|
| Post-deployment regression | Manual dashboard review, 30–60 min | Deployment correlation in <2 min |
| Cascading service failure | Multiple engineers, war room | Single autonomous investigation |
| Database connection exhaustion | Runbook search, trial and error | RAG retrieval + validated playbook |
| Memory leak in Kubernetes | OOM alert + manual log grep | KubernetesAgent + LogsAgent correlation |
| Latency spike with no obvious cause | Cross-team investigation | TraceAgent bottleneck detection |

---

## 4. Key Features

<table>
<thead>
<tr>
<th>Category</th>
<th>Feature</th>
<th>Description</th>
</tr>
</thead>
<tbody>
<tr>
<td rowspan="3">🌊 <strong>Real-Time Ingestion</strong></td>
<td>Multi-topic Kafka consumption</td>
<td>Consumes alerts, logs, metrics, traces, deployments, k8s-events from 6 Kafka topics with manual offset commit</td>
</tr>
<tr>
<td>Dead-letter queues</td>
<td>Failed messages routed to <code>{topic}-dlq</code> for forensics and replay</td>
</tr>
<tr>
<td>Idempotent processing</td>
<td>Redis-backed deduplication prevents double-processing on consumer restart</td>
</tr>
<tr>
<td rowspan="3">⚡ <strong>Stream Processing</strong></td>
<td>Apache Flink correlation</td>
<td>5-minute tumbling windows correlate events across services by service name</td>
</tr>
<tr>
<td>CEP pattern detection</td>
<td>Detects rapid_failure, deployment_regression, cascading_failure patterns</td>
</tr>
<tr>
<td>Event-time watermarks</td>
<td>5-second watermark lag handles out-of-order events correctly</td>
</tr>
<tr>
<td rowspan="4">🧠 <strong>AI Reasoning</strong></td>
<td>LangGraph state machine</td>
<td>14-node directed graph mirrors the investigative process of a senior SRE</td>
</tr>
<tr>
<td>7 specialized agents</td>
<td>Metrics, Logs, Trace, Deployment, Kubernetes, Runbook, RCA agents run in parallel</td>
</tr>
<tr>
<td>Confidence scoring</td>
<td>Validated hypothesis scoring gates automatic vs. human-approved remediation</td>
</tr>
<tr>
<td>Structured output</td>
<td>Pydantic-validated LLM responses — no hallucinated JSON</td>
</tr>
<tr>
<td rowspan="2">📚 <strong>RAG Memory</strong></td>
<td>Historical incident retrieval</td>
<td>pgvector similarity search finds past incidents with the same failure signature</td>
</tr>
<tr>
<td>Runbook retrieval</td>
<td>RunbookAgent retrieves relevant operational procedures at investigation time</td>
</tr>
<tr>
<td rowspan="3">🔭 <strong>Observability</strong></td>
<td>LangSmith tracing</td>
<td>Every LLM call, tool execution, and state transition is traced with latency + token counts</td>
</tr>
<tr>
<td>OpenTelemetry</td>
<td>Distributed traces propagated through the full pipeline</td>
</tr>
<tr>
<td>Prometheus + Grafana</td>
<td>Dashboards for incident throughput, agent latency, LLM token usage, error rates</td>
</tr>
<tr>
<td rowspan="3">🛡️ <strong>Reliability</strong></td>
<td>Circuit breakers</td>
<td>Per-agent circuit breakers prevent cascade failures; partial evidence continues analysis</td>
</tr>
<tr>
<td>Retry with backoff</td>
<td>Tenacity-based exponential backoff on all external calls (LLM, Kafka, DB)</td>
</tr>
<tr>
<td>Workflow checkpointing</td>
<td>LangGraph MemorySaver persists state — workflows resume from last checkpoint after crash</td>
</tr>
<tr>
<td rowspan="2">👤 <strong>Human-in-the-Loop</strong></td>
<td>Approval gates</td>
<td>Low-confidence remediations require explicit engineer approval before execution</td>
</tr>
<tr>
<td>WebSocket streaming</td>
<td>Real-time workflow progress streamed to UI via WebSocket + Redis pubsub</td>
</tr>
</tbody>
</table>

---

## 5. Technology Stack

<details>
<summary><strong>View full technology rationale table</strong></summary>

<table>
<thead>
<tr>
<th>Technology</th>
<th>Role</th>
<th>Why Chosen</th>
<th>Alternatives Considered</th>
<th>Trade-offs</th>
</tr>
</thead>
<tbody>
<tr>
<td><strong>Apache Kafka</strong></td>
<td>Event streaming backbone</td>
<td>Log-compacted, durable, replay-capable message bus. Supports exactly-once semantics and consumer group coordination. Handles millions of events/sec. The industry standard for operational data pipelines.</td>
<td>RabbitMQ, AWS SQS, Google Pub/Sub, NATS</td>
<td>Operational complexity vs. RabbitMQ; self-hosted vs. managed SQS. Kafka's replayability is irreplaceable for incident reconstruction.</td>
</tr>
<tr>
<td><strong>Apache Flink</strong></td>
<td>Stateful stream processing</td>
<td>True event-time processing with watermarks. Stateful operators with fault-tolerant checkpointing. Low-latency (sub-second) windows. Native exactly-once guarantees with Kafka sources.</td>
<td>Apache Spark Streaming, Kafka Streams, AWS Kinesis Data Analytics</td>
<td>Flink has higher operational complexity than Kafka Streams but far superior stateful processing. Spark Streaming has higher latency (micro-batch). Flink's CEP library for pattern detection has no direct equivalent.</td>
</tr>
<tr>
<td><strong>LangGraph</strong></td>
<td>AI workflow orchestration</td>
<td>Stateful, cyclical AI workflows. Supports conditional edges, parallel execution (Send API), human-in-the-loop interrupts, and MemorySaver checkpointing. Models the investigation as an explicit state machine.</td>
<td>Simple LangChain chains, CrewAI, AutoGen, custom asyncio pipelines</td>
<td>More complex to define than a linear LangChain chain. But linear chains can't model "analyze 5 signals in parallel, then synthesize" or "retry from node 7 after checkpoint recovery."</td>
</tr>
<tr>
<td><strong>OpenAI GPT-4.1</strong></td>
<td>LLM backbone</td>
<td>Best-in-class reasoning for multi-step analysis. Structured output (Pydantic) support. Long context window for full incident context. LangChain integration.</td>
<td>Anthropic Claude, Google Gemini, Llama 3 (self-hosted)</td>
<td>API cost vs. self-hosted. GPT-4.1's structured output support is critical for reliable agent results. Configurable via settings — swap to Claude or Llama with one env var.</td>
</tr>
<tr>
<td><strong>PostgreSQL + pgvector</strong></td>
<td>Persistent storage + vector search</td>
<td>Single database for relational incident data AND vector similarity search. No additional infrastructure for RAG. ACID guarantees for incident state. Full SQL for complex queries.</td>
<td>Pinecone, Weaviate, Qdrant (vector); MySQL (relational)</td>
<td>pgvector is slower than purpose-built vector DBs at billion-scale, but more than sufficient for incident history (< 1M docs). Eliminates an entire infrastructure component.</td>
</tr>
<tr>
<td><strong>Redis</strong></td>
<td>Cache, locks, pubsub, idempotency</td>
<td>Distributed locks for idempotent processing. Pub/Sub for WebSocket state streaming. TTL-based workflow checkpoints. Sub-millisecond latency for hot-path lookups.</td>
<td>Memcached, Hazelcast, database-backed locks</td>
<td>Redis is single-threaded; Redis Cluster for high availability adds complexity. Memcached lacks pub/sub and persistence. PostgreSQL advisory locks work but add DB load.</td>
</tr>
<tr>
<td><strong>FastAPI</strong></td>
<td>REST API + WebSockets</td>
<td>Native async support matches the async-first codebase. Automatic OpenAPI docs. WebSocket support for real-time streaming. Pydantic integration for request/response validation.</td>
<td>Django, Flask, aiohttp</td>
<td>Smaller ecosystem than Django. aiohttp is lower-level with less structure. FastAPI's automatic validation eliminates entire categories of input bugs.</td>
</tr>
<tr>
<td><strong>LangSmith</strong></td>
<td>LLM observability</td>
<td>Traces every LLM call with inputs, outputs, latency, token count. Visualizes the agent execution graph. Allows prompt debugging and regression testing. Essential for production LLM systems.</td>
<td>Custom logging, Weights & Biases, Arize Phoenix</td>
<td>Vendor lock-in risk. But the debugging value (seeing exactly what prompt produced a wrong RCA) far outweighs the cost. Disable with one env var.</td>
</tr>
<tr>
<td><strong>OpenTelemetry</strong></td>
<td>Distributed tracing</td>
<td>Vendor-neutral standard. Traces propagate from Kafka consumer → Flink → LangGraph → LLM. Single OTLP exporter works with Jaeger, Tempo, Datadog, New Relic.</td>
<td>Datadog Agent, Jaeger client, AWS X-Ray SDK</td>
<td>OTel SDK adds ~2MB to binary. But vendor-neutral instrumentation means zero lock-in on the observability backend.</td>
</tr>
<tr>
<td><strong>SQLAlchemy (async)</strong></td>
<td>ORM</td>
<td>Async engine with asyncpg driver. Full ORM + raw SQL escape hatch. Alembic migrations. Industry-standard Python ORM.</td>
<td>Tortoise ORM, Piccolo, raw asyncpg</td>
<td>SQLAlchemy's async support requires careful session lifecycle management. Worth it for the mature migration tooling and query builder.</td>
</tr>
<tr>
<td><strong>Docker Compose</strong></td>
<td>Local development</td>
<td>Reproducible environment for all 12 services. Single <code>make dev</code> command. Kubernetes manifests can be generated from Compose files.</td>
<td>Kubernetes (local), Podman Compose</td>
<td>Not production-grade. But for development and demos, the simplicity outweighs the gap with production K8s.</td>
</tr>
</tbody>
</table>

</details>

---

## 6. High-Level Architecture

```mermaid
flowchart TD
    subgraph Sources["📡 Signal Sources"]
        A[Prometheus Alerts]
        B[Application Logs]
        C[Metrics Exporters]
        D[Jaeger/Zipkin Traces]
        E[CI/CD Deployments]
        F[Kubernetes Events]
    end

    subgraph Kafka["🔴 Apache Kafka — Event Bus"]
        K1[alerts topic]
        K2[logs topic]
        K3[metrics topic]
        K4[traces topic]
        K5[deployments topic]
        K6[kubernetes-events topic]
    end

    subgraph Flink["⚡ Apache Flink — Stream Processing"]
        F1[Event Correlator\n5-min tumbling windows]
        F2[Pattern Detector\nCEP — rapid_failure, regression]
        F3[Incident Enricher\nSeverity classification + dedup]
    end

    subgraph Workflow["🧠 LangGraph Workflow Engine"]
        W1[Detect Incident]
        W2[Collect Context]
        W3[Retrieve Historical RAG]
        W4{Parallel Analysis}
        W5[Generate Hypotheses]
        W6[Score Confidence]
        W7{Confidence ≥ 0.5?}
        W8[Generate RCA]
        W9[Generate Remediation]
        W10{HITL Approval?}
        W11[Notify]
    end

    subgraph Agents["🤖 Specialized AI Agents"]
        AG1[MetricsAgent]
        AG2[LogsAgent]
        AG3[TraceAgent]
        AG4[DeploymentAgent]
        AG5[KubernetesAgent]
        AG6[RunbookAgent]
        AG7[RCAAgent]
    end

    subgraph Storage["🗄️ Storage Layer"]
        PG[(PostgreSQL\n+ pgvector)]
        RD[(Redis)]
        CH[(Chroma\noptional)]
    end

    subgraph Notifications["📢 Notifications"]
        SL[Slack]
        JI[Jira]
        WS[WebSocket\nReal-time UI]
    end

    A --> K1
    B --> K2
    C --> K3
    D --> K4
    E --> K5
    F --> K6

    K1 & K2 & K3 & K4 & K5 & K6 --> F1
    F1 --> F2 --> F3

    F3 -->|Enriched IncidentContext| W1
    W1 --> W2 --> W3 --> W4
    W4 --> AG1 & AG2 & AG3 & AG4 & AG5
    AG1 & AG2 & AG3 & AG4 & AG5 --> W5
    W5 --> W6 --> W7
    W3 --> AG6 --> W5
    W7 -->|Yes| W8
    W7 -->|No| W10
    W8 --> AG7 --> W9 --> W10
    W10 -->|Approved| W11
    W11 --> SL & JI & WS

    W2 <--> RD
    W3 <--> PG
    W8 <--> PG
    W9 <--> PG

    style Sources fill:#1a1a2e,stroke:#e94560,color:#eee
    style Kafka fill:#1a1a2e,stroke:#ff6b35,color:#eee
    style Flink fill:#1a1a2e,stroke:#e6526f,color:#eee
    style Workflow fill:#1a1a2e,stroke:#4cc9f0,color:#eee
    style Agents fill:#1a1a2e,stroke:#7209b7,color:#eee
    style Storage fill:#1a1a2e,stroke:#4361ee,color:#eee
    style Notifications fill:#1a1a2e,stroke:#4caf50,color:#eee
```

### Layer Explanations

| Layer | Responsibility | Key Design Choice |
|-------|---------------|-------------------|
| **Signal Sources** | Emit operational events to Kafka | Sources are decoupled — they write to Kafka and know nothing about this system |
| **Apache Kafka** | Durable, ordered event bus | 3 partitions per topic; service name as message key for partition affinity |
| **Apache Flink** | Cross-service correlation in time windows | Event-time processing with 5s watermarks handles late-arriving events |
| **LangGraph Workflow** | Stateful AI investigation pipeline | 14-node state machine with checkpointing — survives crashes |
| **Specialized Agents** | Domain-specific signal analysis | Run in parallel via asyncio.gather; partial failures don't block RCA |
| **Storage Layer** | Incident persistence + vector memory | pgvector keeps the data model unified |
| **Notifications** | Human-facing output | Slack for urgency, Jira for traceability, WebSocket for real-time UI |

---

## 7. Low-Level Architecture

```mermaid
graph LR
    subgraph API["FastAPI Service :8000"]
        R1[POST /incidents]
        R2[GET /incidents]
        R3[PATCH /approve]
        R4[WS /stream]
        MW[RequestLoggingMiddleware\nX-Request-ID]
    end

    subgraph Consumer["Kafka Consumer"]
        KC[SREEventConsumer\naiokafka]
        ER[EventRouter]
        DLQ[DLQ Publisher\n{topic}-dlq]
    end

    subgraph FlinkJobs["Flink Jobs"]
        FJ1[event_correlator.py\nTumbling Window 5m]
        FJ2[pattern_detector.py\nCEP Patterns]
        FJ3[incident_enricher.py\nSeverity + Dedup]
    end

    subgraph LangGraph["LangGraph Engine"]
        LG1[detect_incident_node]
        LG2[collect_context_node]
        LG3[retrieve_historical_node]
        LG4[analyze_metrics_node]
        LG5[analyze_logs_node]
        LG6[analyze_traces_node]
        LG7[analyze_deployment_node]
        LG8[analyze_k8s_node]
        LG9[generate_hypotheses_node]
        LG10[validate_hypotheses_node]
        LG11[score_confidence_node]
        LG12[generate_rca_node]
        LG13[generate_remediation_node]
        LG14[human_approval_node]
        LG15[notify_node]
        MS[MemorySaver\nCheckpointer]
    end

    subgraph AgentPool["Agent Pool"]
        MA[MetricsAgent\nPrometheus HTTP]
        LA[LogsAgent\nLog search + stack trace]
        TA[TraceAgent\nSpan analysis]
        DA[DeploymentAgent\nCI/CD correlation]
        KA[KubernetesAgent\nK8s events]
        RA[RunbookAgent\npgvector RAG]
        RCA[RCAAgent\nSynthesis]
        SUP[SupervisorAgent\nasyncio.gather]
    end

    subgraph StorageLayer["Storage"]
        PG[(PostgreSQL 16\nincidents / raw_events / analyses)]
        PGV[(pgvector\nrunbooks / history)]
        RDS[(Redis 7\nlocks / pubsub / cache)]
        CHR[(Chroma\noptional)]
    end

    subgraph Observability["Observability Stack"]
        LS[LangSmith\nLLM traces]
        OT[OpenTelemetry\nOTLP :4317]
        PR[Prometheus :9090]
        GR[Grafana :3000]
    end

    KC -->|parse + validate| ER
    ER -->|on failure| DLQ
    ER -->|IncidentContext| LG1

    FJ1 --> FJ2 --> FJ3
    FJ3 -->|incidents topic| KC

    R1 -->|trigger workflow| LG1
    R4 <-->|pubsub| RDS

    LG1 --> LG2 --> LG3
    LG3 --> LG4 & LG5 & LG6 & LG7 & LG8
    LG4 --> MA
    LG5 --> LA
    LG6 --> TA
    LG7 --> DA
    LG8 --> KA
    LG3 --> RA
    LG4 & LG5 & LG6 & LG7 & LG8 & RA --> LG9
    LG9 --> LG10 --> LG11
    LG11 -->|confidence < 0.5| LG14
    LG11 -->|confidence ≥ 0.5| LG12
    LG12 --> RCA --> LG13 --> LG14 --> LG15

    LG2 <--> RDS
    LG3 <--> PGV
    LG12 & LG13 --> PG
    LG15 -->|state updates| RDS

    LangGraph --> LS
    LangGraph --> OT
    API --> PR
    OT --> GR
    PR --> GR
    MS <--> RDS
```

> [!NOTE]
> Every arrow in this diagram represents a real data contract — either a Python function call with typed arguments or a serialized JSON message on a network boundary. There are no "magic" connections.

---

## 8. Project Directory Structure

```
ai-sre-copilot/
│
├── 📁 src/                              # All application source code
│   ├── 📁 config/
│   │   └── settings.py                  # Pydantic-settings: all config from env vars
│   │
│   ├── 📁 models/
│   │   └── incident.py                  # SQLAlchemy ORM + Pydantic domain models (Incident, RawEvent, Analysis, Hypothesis, RemediationPlan)
│   │
│   ├── 📁 storage/
│   │   ├── database.py                  # Async SQLAlchemy engine, session factory, init_db(), health_check()
│   │   ├── redis_client.py              # Redis client: get/set/lock/pubsub/JSON helpers
│   │   └── vector_store.py             # VectorStore ABC → PGVectorStore / ChromaVectorStore implementations
│   │
│   ├── 📁 utils/
│   │   ├── retry.py                     # tenacity retry decorators (sync + async) with structured logging
│   │   ├── circuit_breaker.py           # CircuitBreaker class + CircuitBreakerRegistry
│   │   └── idempotency.py              # Redis-backed idempotency: is_processed / mark_processed / store_result
│   │
│   ├── 📁 observability/
│   │   ├── metrics.py                   # Prometheus metrics: incidents_total, agent_latency, llm_tokens_used, etc.
│   │   └── tracing.py                  # OpenTelemetry setup: TracerProvider, OTLP exporter, FastAPI instrumentation
│   │
│   ├── 📁 streaming/
│   │   ├── kafka_consumer.py            # SREEventConsumer (aiokafka): consume → validate → route → commit | DLQ on failure
│   │   └── kafka_producer.py           # SREEventProducer: publish events + incident contexts to Kafka topics
│   │
│   ├── 📁 agents/
│   │   ├── base.py                      # BaseAgent ABC: retry, circuit breaker, Prometheus tracking, LangSmith logging
│   │   ├── metrics_agent.py             # Analyzes metric anomalies (error rate, latency P99, saturation)
│   │   ├── logs_agent.py               # Finds error patterns, stack traces, log volume spikes
│   │   ├── trace_agent.py              # Identifies slow spans, bottleneck services, error spans
│   │   ├── deployment_agent.py         # Correlates incidents with recent deployments + diffs
│   │   ├── kubernetes_agent.py         # Analyzes pod crashes, OOMKilled, CrashLoopBackOff events
│   │   ├── runbook_agent.py            # RAG: similarity-searches vector store for runbooks + similar incidents
│   │   ├── rca_agent.py               # Synthesizes all agent outputs into structured Root Cause Analysis
│   │   └── supervisor.py              # SupervisorAgent: asyncio.gather on all agents, handles partial failures
│   │
│   ├── 📁 workflows/
│   │   ├── state.py                    # WorkflowState TypedDict: all 25+ fields for the full incident lifecycle
│   │   ├── nodes.py                    # 14 async node functions — one per LangGraph node
│   │   └── graph.py                   # StateGraph definition, edges, conditional routing, MemorySaver compile
│   │
│   └── 📁 api/
│       ├── main.py                     # FastAPI app factory: lifespan, middleware, routers, exception handlers
│       ├── middleware.py               # RequestLoggingMiddleware: X-Request-ID, structured request/response logs
│       └── 📁 routers/
│           ├── health.py               # /health, /health/ready (checks DB+Redis+Kafka), /health/live
│           └── incidents.py           # CRUD endpoints + PATCH /approve + WebSocket /stream
│
├── 📁 flink/                           # PyFlink streaming jobs
│   ├── Dockerfile                      # Flink 1.19 + Python deps
│   ├── requirements.txt
│   └── 📁 jobs/
│       ├── event_correlator.py         # 5-min tumbling window: alert_count + error_count per service → incidents topic
│       ├── pattern_detector.py         # CEP: rapid_failure / deployment_regression / cascading_failure
│       └── incident_enricher.py       # Severity classification, dedup with 10-min keyed state TTL
│
├── 📁 infrastructure/
│   ├── 📁 prometheus/
│   │   └── prometheus.yml              # Scrape configs: api :8001, kafka, node-exporter
│   ├── 📁 grafana/
│   │   └── 📁 provisioning/           # Auto-provisioned datasources + dashboards
│   ├── 📁 otel/
│   │   └── config.yml                 # OTel Collector: OTLP receiver → Prometheus + logging exporters
│   └── 📁 kafka/
│       └── init-topics.sh             # Creates all 7 topics with 3 partitions each
│
├── 📁 tests/
│   ├── conftest.py                     # Shared fixtures: mock_redis, mock_db, sample_incident_context, mock_openai
│   ├── 📁 unit/
│   │   ├── test_utils.py              # Circuit breaker + retry tests (8 cases)
│   │   ├── test_models.py             # Pydantic model validation tests
│   │   └── test_workflow_state.py     # WorkflowState factory tests
│   └── 📁 integration/
│       └── test_api.py               # FastAPI endpoint tests with httpx.AsyncClient
│
├── 📁 scripts/
│   ├── simulate_incident.py           # Publishes 21-event sequence to Kafka simulating payment-service regression
│   ├── seed_data.py                   # Seeds pgvector with 5 historical incidents + 5 runbooks
│   └── setup.sh                      # One-command local setup: deps → docker → migrate → seed
│
├── 📁 alembic/
│   ├── env.py                         # Async alembic env with Base.metadata
│   └── 📁 versions/
│       └── 001_initial_schema.py      # Creates incidents, raw_events, analyses tables + enums + indexes
│
├── docker-compose.yml                 # 12 services: kafka, zookeeper, postgres, redis, flink, prometheus, grafana, otel-collector, api
├── Dockerfile                         # Multi-stage: builder (pip install) → runtime (non-root, port 8000)
├── pyproject.toml                     # Dependencies, ruff, mypy, pytest config
├── alembic.ini                        # Alembic migration config
├── Makefile                           # Developer commands: dev, run, test, lint, simulate-incident
└── .env.example                       # All environment variables with documentation
```

---

## 9. End-to-End Request Flow

```mermaid
sequenceDiagram
    autonumber
    participant PM as Prometheus/AlertManager
    participant KF as Kafka
    participant FL as Apache Flink
    participant KC as Kafka Consumer
    participant LG as LangGraph Engine
    participant SUP as SupervisorAgent
    participant MA as MetricsAgent
    participant LA as LogsAgent
    participant TA as TraceAgent
    participant DA as DeploymentAgent
    participant RA as RunbookAgent
    participant RC as RCAAgent
    participant PG as PostgreSQL+pgvector
    participant RD as Redis
    participant SL as Slack
    participant JI as Jira

    PM->>KF: Publish alert: payment-service latency HIGH (alerts topic)
    Note over KF: 4 more events published:<br/>metric spike, 5 logs, 2 traces, 1 deployment

    KF->>FL: Stream all 6 topics to Flink
    FL->>FL: 5-min tumbling window: correlate by service="payment-service"
    FL->>FL: Pattern Detector: deployment_regression pattern matched
    FL->>FL: Incident Enricher: severity=HIGH, dedup check passes
    FL->>KF: Publish IncidentContext to incidents topic

    KC->>KF: Poll incidents topic
    KC->>RD: Check idempotency key (correlation_id)
    RD-->>KC: Key not seen — proceed
    KC->>LG: Invoke workflow with IncidentContext

    LG->>LG: detect_incident_node — validate context, set status=investigating
    LG->>RD: collect_context_node — fetch recent events from cache
    LG->>PG: retrieve_historical_node — pgvector similarity search
    PG-->>LG: 3 similar incidents (cosine similarity > 0.85)

    par Parallel Agent Analysis
        LG->>MA: analyze_metrics_node
        MA->>MA: Query Prometheus API — latency_p99=2500ms, error_rate=12%
        MA-->>LG: {anomalies: [latency_spike, error_rate_spike], confidence: 0.9}

        LG->>LA: analyze_logs_node
        LA->>LA: Extract error patterns — "Timeout waiting for DB"
        LA-->>LG: {error_patterns: [db_timeout], stack_traces: [...], confidence: 0.85}

        LG->>TA: analyze_traces_node
        TA->>TA: Find slow spans — payment-db span P99=2400ms
        TA-->>LG: {bottleneck_service: payment-db, p99_latency_ms: 2400, confidence: 0.88}

        LG->>DA: analyze_deployment_node
        DA->>DA: payment-service v2.3.1 deployed 8min before incident
        DA-->>LG: {suspect_deployment: {version: "v2.3.1"}, timing_correlation: true, confidence: 0.92}

        LG->>RA: retrieve_runbooks_node
        RA->>PG: similarity_search("database timeout payment service")
        PG-->>RA: "DB Connection Pool Exhaustion Runbook"
        RA-->>LG: {relevant_runbooks: [...], recommended_steps: [...]}
    end

    LG->>LG: generate_hypotheses_node — 3 hypotheses generated
    LG->>LG: validate_hypotheses_node — evidence cross-checked
    LG->>LG: score_confidence_node — confidence=0.89 (≥ 0.5 threshold)

    LG->>RC: generate_rca_node
    RC->>RC: Synthesize all agent outputs into structured RCA
    RC-->>LG: {root_cause: "v2.3.1 introduced missing DB index...", confidence: 0.89}

    LG->>LG: generate_remediation_node — 3-step remediation plan
    LG->>PG: Persist incident + RCA + remediation plan

    LG->>RD: notify_node — publish to Redis pubsub
    RD-->>LG: WebSocket clients notified

    LG->>SL: Post structured incident summary
    LG->>JI: Create issue SRE-4821

    KC->>KF: Commit Kafka offset (manual commit)
    KC->>RD: Mark correlation_id as processed (idempotency)
```

### Step-by-Step Explanation

| Step | Component | Action | Key Design Point |
|------|-----------|--------|-----------------|
| 1–5 | Signal Sources → Kafka | Events published to topic-specific channels | Each source is independent; no shared state |
| 6–9 | Flink | Correlate, pattern match, enrich, deduplicate | Event-time windows handle out-of-order delivery |
| 10–11 | Kafka Consumer | Idempotency check before processing | Redis SET NX prevents double-processing on restart |
| 12–14 | LangGraph Nodes 1–3 | Validate, collect context, retrieve memory | RAG retrieval runs before agent analysis to inject history into prompts |
| 15–19 | Parallel Agents | 5 agents run simultaneously | `asyncio.gather` — total time = slowest agent, not sum of all |
| 20–22 | Hypothesis + Scoring | Generate and validate hypotheses | Confidence gate: < 0.5 forces human approval regardless of content |
| 23–24 | RCA + Remediation | Synthesize findings into actionable output | Pydantic-validated structured output — no free-text JSON parsing |
| 25–27 | Notifications | Slack, Jira, WebSocket | Manual Kafka commit only happens after successful notification |

---

## 10. LangGraph Workflow (State Machine)

```mermaid
stateDiagram-v2
    [*] --> DetectIncident

    DetectIncident --> CollectContext : context validated
    DetectIncident --> [*] : invalid context

    CollectContext --> RetrieveHistorical : context enriched

    RetrieveHistorical --> AnalyzeMetrics : parallel fork
    RetrieveHistorical --> AnalyzeLogs : parallel fork
    RetrieveHistorical --> AnalyzeTraces : parallel fork
    RetrieveHistorical --> AnalyzeDeployment : parallel fork
    RetrieveHistorical --> AnalyzeK8s : parallel fork
    RetrieveHistorical --> RetrieveRunbooks : parallel fork

    AnalyzeMetrics --> GenerateHypotheses : findings ready
    AnalyzeLogs --> GenerateHypotheses : findings ready
    AnalyzeTraces --> GenerateHypotheses : findings ready
    AnalyzeDeployment --> GenerateHypotheses : findings ready
    AnalyzeK8s --> GenerateHypotheses : findings ready
    RetrieveRunbooks --> GenerateHypotheses : runbooks ready

    GenerateHypotheses --> ValidateHypotheses : hypotheses generated
    ValidateHypotheses --> ScoreConfidence : validation complete

    ScoreConfidence --> GenerateRCA : confidence ≥ 0.5
    ScoreConfidence --> HumanApproval : confidence < 0.5

    GenerateRCA --> GenerateRemediation : RCA complete
    GenerateRemediation --> HumanApproval : plan ready

    HumanApproval --> Notify : approved / auto-approved
    HumanApproval --> [*] : rejected / timeout

    Notify --> [*] : notifications sent
```

### Node Reference

<details>
<summary><strong>Expand full node descriptions</strong></summary>

| Node | Input Fields | Output Fields | Purpose | Error Behavior |
|------|-------------|---------------|---------|---------------|
| `detect_incident_node` | `incident_context` | `status`, `severity`, `service` | Validates the IncidentContext from Flink. Sets initial workflow metadata. | Terminates workflow on invalid context |
| `collect_context_node` | `incident_context` | `collected_events` | Queries Redis for recent events from the same service (last 30 min). Enriches context with in-flight data. | Logs cache miss, continues with Flink-provided context |
| `retrieve_historical_node` | `service`, `severity` | `historical_incidents`, `similar_runbooks` | pgvector similarity search against historical incidents and runbooks. Results injected into subsequent agent prompts. | Returns empty list on vector store failure; agents proceed without history |
| `analyze_metrics_node` | `incident_context`, `historical_incidents` | `metrics_analysis` | Invokes MetricsAgent. Queries Prometheus for error rate, latency P99, saturation. Returns structured anomaly report. | Circuit breaker opens after 5 failures; partial results stored |
| `analyze_logs_node` | `incident_context` | `logs_analysis` | Invokes LogsAgent. Extracts error patterns, stack traces, frequency analysis. | Continues with empty findings on failure |
| `analyze_traces_node` | `incident_context` | `trace_analysis` | Invokes TraceAgent. Finds slow spans, error spans, bottleneck services. | Continues with empty findings on failure |
| `analyze_deployment_node` | `incident_context` | `deployment_analysis` | Invokes DeploymentAgent. Correlates incident timestamp with recent deployments. | Continues with empty findings on failure |
| `analyze_k8s_node` | `incident_context` | `k8s_analysis` | Invokes KubernetesAgent. Identifies OOMKilled, CrashLoop, resource saturation. | Continues with empty findings on failure |
| `generate_hypotheses_node` | All analysis fields | `hypotheses` | LLM generates 3–5 ranked hypotheses from all agent outputs. Each hypothesis includes supporting + contradicting evidence. | Falls back to single hypothesis based on highest-confidence agent |
| `validate_hypotheses_node` | `hypotheses`, all analyses | `validated_hypotheses` | Cross-references each hypothesis against available evidence. Removes contradicted hypotheses. | Returns unvalidated hypotheses on LLM failure |
| `score_confidence_node` | `validated_hypotheses` | `confidence_score` | Weighted average of hypothesis confidence scores. Score < 0.5 triggers human approval gate. | Defaults to 0.3 (triggers HITL) on scoring failure |
| `generate_rca_node` | All analysis + hypotheses | `rca` | Invokes RCAAgent. Generates structured markdown RCA: root cause, timeline, contributing factors, impact. | Stored as partial RCA with error annotation |
| `generate_remediation_node` | `rca`, `similar_runbooks` | `remediation_plan` | Generates RemediationPlan with ordered steps, risk levels, rollback commands. Marks `requires_human_approval=True` if any step has risk_level > LOW. | Returns empty plan; HITL required |
| `human_approval_node` | `remediation_plan`, `requires_human_approval` | `approved`, `approved_by` | If `requires_human_approval=True` or `confidence < 0.5`: publishes to Redis channel, waits up to 300s for engineer response. | Timeout → rejects remediation; incident status = PENDING |
| `notify_node` | Full state | `notifications_sent` | Posts to Slack with incident summary + RCA link. Creates Jira ticket. Publishes final state to Redis pubsub for WebSocket clients. | Non-blocking; failures logged but don't fail workflow |

</details>

### The Confidence Gate (Critical Design Point)

```mermaid
flowchart LR
    SC[Score Confidence\nNode] --> D{confidence_score}
    D -->|≥ 0.5\nHigh confidence| RCA[Generate RCA\nautomatically]
    D -->|< 0.5\nLow confidence| HA[Human Approval\nGate]
    HA -->|Approved| RCA
    HA -->|Rejected / Timeout| END([Incident Parked\nfor Manual Review])
```

> [!WARNING]
> The confidence threshold (default 0.5) is a safety mechanism — not a quality metric. An RCA with confidence 0.49 may still be correct; the gate exists because automated remediation on an incorrect diagnosis can cause more damage than the original incident.

---

## 11. Multi-Agent Architecture

```mermaid
graph TB
    SUP[🎯 SupervisorAgent\nasyncio.gather orchestration]

    MA[📊 MetricsAgent\nPrometheus query + anomaly detection]
    LA[📋 LogsAgent\nError pattern + stack trace extraction]
    TA[🔗 TraceAgent\nSlow span + bottleneck detection]
    DA[🚀 DeploymentAgent\nDeployment timing correlation]
    KA[☸️ KubernetesAgent\nPod events + resource analysis]
    RA[📚 RunbookAgent\nRAG vector search]
    RCA[🧬 RCAAgent\nRoot cause synthesis]

    SUP --> MA & LA & TA & DA & KA & RA
    MA & LA & TA & DA & KA & RA --> RCA
    RCA --> SUP
```

<details>
<summary><strong>MetricsAgent</strong></summary>

**Role:** Analyzes metric anomalies to quantify the blast radius of the incident.

**System Prompt Focus:** "You are a Senior SRE analyzing Prometheus metrics. Identify anomalies in error rate, latency P99/P95, saturation (CPU/memory), and traffic. Distinguish symptoms from causes."

**Inputs:** Metric events from IncidentContext, Prometheus API endpoint
**Tools:** `query_prometheus(query, start, end)`, `get_metric_history(metric_name, service, hours)`
**Outputs:**
```json
{
  "anomalies": ["latency_spike", "error_rate_spike"],
  "error_rate": 0.12,
  "latency_p99": 2500,
  "saturation": {"cpu": 0.65, "memory": 0.89},
  "baseline_comparison": {...},
  "confidence": 0.90
}
```
**Failure Handling:** Circuit breaker after 5 consecutive Prometheus query failures. Returns `confidence=0.0` with error annotation. Supervisor continues with other agent results.

</details>

<details>
<summary><strong>LogsAgent</strong></summary>

**Role:** Finds the "what happened" signal in logs — specific error messages, stack traces, and their frequency.

**System Prompt Focus:** "You are analyzing application logs during an incident. Extract distinct error patterns, count their frequency, identify stack traces, and determine if log volume changed abnormally."

**Inputs:** Log events from IncidentContext
**Tools:** `search_logs(pattern, service, window)`, `extract_stack_traces(logs)`, `count_error_frequency(logs)`
**Outputs:**
```json
{
  "error_patterns": ["Timeout waiting for DB connection"],
  "stack_traces": [{"exception": "DBTimeoutError", "frame": "payment_service.db:142"}],
  "top_errors": [{"message": "...", "count": 847}],
  "log_volume_spike": true,
  "confidence": 0.85
}
```
**Failure Handling:** Returns empty findings; RCA still generated from other agents.

</details>

<details>
<summary><strong>TraceAgent</strong></summary>

**Role:** Pinpoints the exact service and operation causing latency by analyzing distributed traces.

**System Prompt Focus:** "Analyze distributed traces to find the root bottleneck. Identify which spans are slow, which service dependencies are failing, and whether the slowness is in the service itself or a downstream dependency."

**Inputs:** Trace events from IncidentContext
**Tools:** `get_trace_details(trace_id)`, `find_slow_spans(threshold_ms)`, `detect_error_spans()`
**Outputs:**
```json
{
  "bottleneck_service": "payment-db",
  "slow_spans": [{"operation": "db.query", "duration_ms": 2400, "service": "payment-db"}],
  "error_spans": [],
  "p99_latency_ms": 2400,
  "confidence": 0.88
}
```

</details>

<details>
<summary><strong>DeploymentAgent</strong></summary>

**Role:** Answers "did something change?" — the most common root cause of production incidents.

**System Prompt Focus:** "Analyze recent deployments and correlate them with the incident timeline. A deployment 5–15 minutes before an incident is highly suspicious. Look at what changed in the deployment."

**Inputs:** Deployment events, incident timestamp
**Tools:** `get_recent_deployments(service, hours=2)`, `get_deployment_diff(deployment_id)`, `check_deployment_timing(deployment_time, incident_time)`
**Outputs:**
```json
{
  "suspect_deployment": {"service": "payment-service", "version": "v2.3.1", "deployed_at": "..."},
  "deployment_timing_correlation": true,
  "minutes_before_incident": 8,
  "services_deployed": ["payment-service"],
  "changelog_summary": "Added connection pool config change",
  "confidence": 0.92
}
```

</details>

<details>
<summary><strong>KubernetesAgent</strong></summary>

**Role:** Identifies infrastructure-level symptoms that application metrics often miss.

**Inputs:** Kubernetes events from IncidentContext
**Tools:** `get_pod_events(namespace, service)`, `get_deployment_status(service)`, `check_resource_limits(namespace, service)`
**Outputs:**
```json
{
  "pod_issues": ["payment-service-7d9f-x4k2 OOMKilled"],
  "oom_kills": 3,
  "crashloop_pods": [],
  "resource_saturation": {"memory_limit_hit": true, "cpu_throttling": false},
  "confidence": 0.78
}
```

</details>

<details>
<summary><strong>RunbookAgent</strong></summary>

**Role:** The organizational memory layer — retrieves what the team already knows about this type of failure.

**Inputs:** IncidentContext, vector store
**Query Construction:** Combines service name + error patterns + severity into embedding query
**Retrieval:** pgvector cosine similarity search, top-3 results with score > 0.7
**Outputs:**
```json
{
  "relevant_runbooks": [
    {"title": "DB Connection Pool Exhaustion", "url": "...", "similarity": 0.91}
  ],
  "similar_incidents": [
    {"id": "INC-1203", "rca": "Connection pool misconfigured after deploy", "resolved_in": "22min"}
  ],
  "recommended_steps": ["Check connection pool config", "Review recent deploys", "Scale connection pool temporarily"]
}
```

</details>

<details>
<summary><strong>RCAAgent</strong></summary>

**Role:** The synthesis layer — takes all 6 agent outputs and produces a coherent, structured RCA.

**System Prompt:** Instructs the LLM to act as a Senior SRE writing a formal post-mortem. Requires: root cause statement, timeline, contributing factors, impact assessment, confidence justification.

**Inputs:** All agent AgentResult objects, historical incidents, validated hypotheses
**Structured Output Schema (Pydantic):**
```python
class RCAOutput(BaseModel):
    root_cause: str
    contributing_factors: list[str]
    timeline: list[TimelineEvent]
    impact: str
    confidence: float
    evidence_quality: Literal["strong", "moderate", "weak"]
```

</details>

<details>
<summary><strong>SupervisorAgent</strong></summary>

**Role:** Orchestration layer — runs agents in parallel, handles partial failures, aggregates results.

**Key Implementation:**
```python
results = await asyncio.gather(
    metrics_agent.analyze(context, state),
    logs_agent.analyze(context, state),
    trace_agent.analyze(context, state),
    deployment_agent.analyze(context, state),
    kubernetes_agent.analyze(context, state),
    return_exceptions=True  # partial failure tolerance
)
```

`return_exceptions=True` is critical: if TraceAgent raises an exception, the other 4 results are still valid and RCA proceeds with available evidence.

</details>

---

## 12. Apache Flink Processing

```mermaid
flowchart LR
    subgraph Sources["Kafka Sources"]
        S1[alerts\n3 partitions]
        S2[logs\n3 partitions]
        S3[metrics\n3 partitions]
        S4[traces\n3 partitions]
        S5[deployments\n3 partitions]
        S6[kubernetes-events\n3 partitions]
    end

    subgraph Flink["Flink Pipeline"]
        W[Assign Event-Time\nWatermark lag: 5s]
        K[Key By\nservice_name]
        TW[Tumbling Window\n5 minutes]
        AGG[Aggregate\nalert_count + error_count]
        CEP1[CEP Pattern\nrapid_failure]
        CEP2[CEP Pattern\ndeployment_regression]
        CEP3[CEP Pattern\ncascading_failure]
        EN[Incident Enricher\nSeverity + Dedup]
        CP[Checkpoint\nevery 30s → Kafka]
    end

    subgraph Sink["Kafka Sink"]
        INC[incidents topic]
    end

    S1 & S2 & S3 & S4 & S5 & S6 --> W
    W --> K --> TW --> AGG
    AGG --> CEP1 & CEP2 & CEP3
    CEP1 & CEP2 & CEP3 --> EN --> INC
    TW -.->|state snapshot| CP
```

### Why Flink Over Spark Streaming?

| Criterion | Apache Flink | Spark Streaming |
|-----------|-------------|-----------------|
| **Processing model** | True streaming (record-at-a-time) | Micro-batch (every N seconds) |
| **Latency** | Sub-second | 1–10 seconds minimum |
| **Event-time support** | Native watermarks + out-of-order handling | Limited, requires manual workarounds |
| **Stateful operators** | First-class (RocksDB backend) | Limited, checkpointed RDDs |
| **CEP library** | Built-in `flink-cep` | Requires Spark Structured Streaming + custom code |
| **Exactly-once with Kafka** | Native (2-phase commit) | Requires careful offset management |

For incident correlation, the 1–10 second micro-batch latency of Spark Streaming is unacceptable — a 5-second watermark in Flink still processes most events within 10 seconds of arrival.

### Event-Time Processing

Events carry a `event_time` field (the timestamp they were generated, not when they arrived). Flink uses this for windowing with a 5-second watermark lag:

```
Real time: ─────────────────────────────→
           T=0    T=5    T=10   T=15   T=20

Events:     [e1]  [e3] [e2]  [e4]  [e5]
            T=1   T=9  T=7   T=12  T=18
                       ↑ late by 2s, still in window

Watermark:        T=4   T=4   T=9   T=9   T=15
                        ↑ T=9 event hasn't arrived yet, watermark waits

Window [0,5): fires when watermark passes T=10
Window [5,10): fires when watermark passes T=15
```

### CEP Patterns

| Pattern | Trigger Condition | Confidence | Output |
|---------|-----------------|-----------|--------|
| `rapid_failure` | ≥ 3 alerts from same service within 2 minutes | HIGH | Incident with severity=CRITICAL |
| `deployment_regression` | Deployment event followed by error_count > 10 within 10 minutes | HIGH | Incident with suspect_deployment metadata |
| `cascading_failure` | Errors detected in ≥ 3 distinct services within 5 minutes | CRITICAL | Multi-service incident |

### Exactly-Once Guarantees

Flink achieves exactly-once end-to-end with Kafka through a **two-phase commit** protocol:
1. Flink checkpoints its operator state every 30 seconds
2. Kafka transactions are pre-committed at checkpoint start
3. Transactions are committed when the checkpoint completes successfully
4. On failure, Flink restores from the last completed checkpoint and aborts uncommitted transactions

---

## 13. Kafka Design

### Topic Configuration

<table>
<thead>
<tr>
<th>Topic</th>
<th>Partitions</th>
<th>Producers</th>
<th>Consumers</th>
<th>Retention</th>
<th>Message Key</th>
<th>Purpose</th>
</tr>
</thead>
<tbody>
<tr>
<td><code>alerts</code></td>
<td>3</td>
<td>AlertManager, custom exporters</td>
<td>Flink Event Correlator</td>
<td>7 days</td>
<td>service_name</td>
<td>Prometheus/PagerDuty alert firings</td>
</tr>
<tr>
<td><code>logs</code></td>
<td>3</td>
<td>Fluentd, Logstash</td>
<td>Flink Event Correlator</td>
<td>3 days</td>
<td>service_name</td>
<td>Application log events (ERROR level)</td>
</tr>
<tr>
<td><code>metrics</code></td>
<td>3</td>
<td>Metrics exporters</td>
<td>Flink Event Correlator</td>
<td>3 days</td>
<td>service_name</td>
<td>Metric snapshots (error_rate, latency)</td>
</tr>
<tr>
<td><code>traces</code></td>
<td>3</td>
<td>Jaeger collector</td>
<td>Flink Event Correlator</td>
<td>3 days</td>
<td>trace_id</td>
<td>Distributed trace spans</td>
</tr>
<tr>
<td><code>deployments</code></td>
<td>3</td>
<td>CI/CD pipelines (GitHub Actions, ArgoCD)</td>
<td>Flink Event Correlator</td>
<td>30 days</td>
<td>service_name</td>
<td>Deployment events with version + diff</td>
</tr>
<tr>
<td><code>kubernetes-events</code></td>
<td>3</td>
<td>k8s-event-exporter</td>
<td>Flink Event Correlator</td>
<td>3 days</td>
<td>namespace/pod</td>
<td>Pod restarts, OOM kills, scheduling events</td>
</tr>
<tr>
<td><code>incidents</code></td>
<td>3</td>
<td>Flink Incident Enricher</td>
<td>SREEventConsumer (API)</td>
<td>30 days</td>
<td>correlation_id</td>
<td>Enriched IncidentContext ready for LangGraph</td>
</tr>
<tr>
<td><code>{topic}-dlq</code></td>
<td>1</td>
<td>SREEventConsumer (on failure)</td>
<td>Manual inspection / replay tooling</td>
<td>90 days</td>
<td>original_key</td>
<td>Failed messages for forensics + replay</td>
</tr>
</tbody>
</table>

### Ordering and Partition Affinity

Messages use `service_name` as the partition key. This guarantees that all events for `payment-service` land on the same Kafka partition in the correct order. Within a partition, Kafka guarantees strict ordering.

```
Partition 0: payment-service events → always processed in order
Partition 1: auth-service events
Partition 2: inventory-service events
```

### Consumer Group Design

| Consumer Group | Topics | Parallelism |
|---------------|--------|-------------|
| `flink-correlator` | alerts, logs, metrics, traces, deployments, k8s-events | 1 Flink task per partition |
| `sre-copilot-group` | incidents | API instances (max = partition count = 3) |

### Dead-Letter Queue Pattern

```
Normal flow:     Kafka → Consumer → Process → Commit offset
DLQ flow:        Kafka → Consumer → Process fails (3 retries) → Publish to {topic}-dlq → Commit offset
DLQ replay:      Manual: kafka-console-consumer → re-publish to original topic after fix
```

The consumer always commits the offset after DLQ publish. This prevents the bad message from blocking the entire partition indefinitely.

---

## 14. RAG Pipeline

```mermaid
flowchart TD
    subgraph Ingestion["📥 Document Ingestion (seed_data.py)"]
        D1[Historical Incident Reports]
        D2[Operational Runbooks]
        D3[Post-Mortem Documents]
        EMB[OpenAI text-embedding-3-small\n1536 dimensions]
        PGV[(pgvector\nsre_incidents collection)]
    end

    subgraph Retrieval["🔍 Runtime Retrieval (RunbookAgent)"]
        Q[Query: service + error patterns\n+ severity + timeline]
        QEMB[Embed query\ntext-embedding-3-small]
        SIM[Cosine Similarity Search\nSELECT ... ORDER BY embedding <=> query_emb LIMIT 5]
        RANK[Score threshold: > 0.70]
        CTX[Inject into Agent Prompt]
    end

    D1 & D2 & D3 -->|chunk: 512 tokens, overlap: 50| EMB
    EMB -->|store vector + metadata| PGV

    Q --> QEMB --> SIM
    PGV --> SIM --> RANK --> CTX
```

### Document Schema

```python
# Each document stored in pgvector:
{
    "content": "## DB Connection Pool Exhaustion Runbook\n\n### Symptoms\n...",
    "metadata": {
        "type": "runbook",          # runbook | historical_incident
        "service": "payment-service",
        "severity": "high",
        "tags": ["database", "connection-pool", "timeout"],
        "incident_id": "INC-1203",  # for historical incidents
        "resolved_in_minutes": 22,
        "created_at": "2024-11-15T14:30:00Z"
    }
}
```

### Retrieval Quality

The RunbookAgent constructs a rich query rather than just the alert name:

```python
query = f"""
Service: {context.service}
Error patterns: {', '.join(log_findings.get('error_patterns', []))}
Metric anomalies: {', '.join(metric_findings.get('anomalies', []))}
Severity: {context.severity}
K8s issues: {', '.join(k8s_findings.get('pod_issues', []))}
"""
```

This composite query dramatically improves recall compared to single-keyword lookups. The agent retrieves both exact runbook matches AND similar past incidents, then the RCAAgent uses both to generate the final recommendation.

---

## 15. LangSmith Observability

Every LangGraph node, every agent invocation, and every LLM call is automatically traced in LangSmith.

### What Gets Traced

| Artifact | LangSmith Data |
|---------|---------------|
| **LLM call** | Prompt text, completion text, model, temperature, latency, input tokens, output tokens, cost estimate |
| **Agent execution** | Agent name, tool calls, sub-chain traces, total latency |
| **Tool call** | Tool name, input arguments, output, latency, errors |
| **Workflow node** | Node name, input state (serialized), output state delta, latency |
| **Full workflow run** | Correlation ID, total duration, all node traces nested |

### Enabling LangSmith

```bash
# In .env
LANGCHAIN_TRACING_V2=true
LANGCHAIN_API_KEY=ls__your_key
LANGCHAIN_PROJECT=ai-sre-copilot
```

No code changes required — LangChain automatically instruments all chains, agents, and LLM calls.

### Production Value

LangSmith is indispensable for:
- **Debugging wrong RCAs**: Replay the exact prompt that produced an incorrect root cause
- **Prompt regression testing**: Compare agent output before/after prompt changes
- **Cost monitoring**: Token usage per incident type, per agent, per model
- **Latency profiling**: Identify which agent is the bottleneck in the parallel phase
- **Error root-causing**: See exactly which tool call or LLM call in a 14-node workflow failed

> [!TIP]
> In production, filter LangSmith by `correlation_id` tag to see the complete trace for a specific incident — from first Kafka message to final Slack notification.

---

## 16. Error Handling & Fault Tolerance

### Failure Scenario Matrix

<table>
<thead>
<tr>
<th>Failure</th>
<th>Detection</th>
<th>Immediate Response</th>
<th>Recovery</th>
<th>Worst Case</th>
</tr>
</thead>
<tbody>
<tr>
<td><strong>Kafka unavailable</strong></td>
<td>aiokafka connection error on poll</td>
<td>Retry with exponential backoff (1s → 30s)</td>
<td>Kafka reconnects; consumer resumes from last committed offset</td>
<td>Events buffered in Kafka; processed when Kafka recovers (no data loss)</td>
</tr>
<tr>
<td><strong>LLM timeout / rate limit</strong></td>
<td>openai.APITimeoutError or 429</td>
<td>Retry 3× with exponential backoff + jitter</td>
<td>If 3× fails: agent returns confidence=0.0; workflow continues without that agent's findings</td>
<td>RCA generated with reduced evidence; confidence score drops → HITL triggered</td>
</tr>
<tr>
<td><strong>Redis unavailable</strong></td>
<td>redis.ConnectionError on any call</td>
<td>Log error, skip idempotency check</td>
<td>Fall back to PostgreSQL for workflow state; pubsub unavailable (WebSocket clients disconnect)</td>
<td>Potential duplicate processing of one incident on restart</td>
</tr>
<tr>
<td><strong>PostgreSQL unavailable</strong></td>
<td>asyncpg.PostgresConnectionError</td>
<td>Retry 3× with backoff</td>
<td>Incident state held in memory; persisted when DB recovers</td>
<td>Workflow completes but incident not persisted; notifications still sent</td>
</tr>
<tr>
<td><strong>Agent tool failure</strong></td>
<td>Tool raises exception inside agent</td>
<td>Circuit breaker records failure; agent returns empty findings</td>
<td>After 5 failures: circuit OPEN for 60s; calls rejected immediately (fail fast)</td>
<td>RCA generated without that signal type; confidence score reflects missing data</td>
</tr>
<tr>
<td><strong>Flink job failure</strong></td>
<td>Flink health check / job status API</td>
<td>Flink restores from last checkpoint (30s)</td>
<td>Job resumes; at-most-once message loss possible in last 30s window</td>
<td>30 seconds of events must be reprocessed; Kafka offset committed only after successful checkpoint</td>
</tr>
<tr>
<td><strong>LangGraph node crash</strong></td>
<td>Exception propagation in node function</td>
<td>Exception caught; error appended to <code>state["errors"]</code></td>
<td>MemorySaver checkpoint allows workflow resume from last successful node</td>
<td>Node skipped; downstream nodes use partial state; RCA generated with caveats</td>
</tr>
<tr>
<td><strong>Low confidence RCA</strong></td>
<td>confidence_score < 0.5</td>
<td>Workflow paused at human_approval_node</td>
<td>Engineer reviews evidence, approves or rejects</td>
<td>Approval timeout (300s): incident marked PENDING_APPROVAL; engineer paged directly</td>
</tr>
</tbody>
</table>

### Circuit Breaker State Machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED : initial state
    CLOSED --> OPEN : failure_count ≥ threshold (5)
    OPEN --> HALF_OPEN : recovery_timeout elapsed (60s)
    HALF_OPEN --> CLOSED : probe call succeeds
    HALF_OPEN --> OPEN : probe call fails
    CLOSED --> CLOSED : call succeeds (reset failure count)
```

Each agent has an independent circuit breaker registered in `CircuitBreakerRegistry`. When an agent's circuit is OPEN, its `analyze()` call immediately raises `CircuitBreakerOpenError` — the SupervisorAgent catches it and continues with the other agents' results.

---

## 17. Edge Cases

<table>
<thead>
<tr>
<th>Edge Case</th>
<th>Detection Mechanism</th>
<th>Handling Strategy</th>
<th>Recovery Path</th>
</tr>
</thead>
<tbody>
<tr>
<td><strong>Duplicate alerts</strong> (same alert fired 10× from Alertmanager)</td>
<td>Idempotency key = hash(correlation_id + event_payload)</td>
<td>Redis SET NX — only first occurrence processed; duplicates discarded</td>
<td>After 24h TTL, key expires; replay is safe</td>
</tr>
<tr>
<td><strong>Out-of-order events</strong></td>
<td>Flink event-time watermark lag (5s)</td>
<td>Events up to 5s late accepted into correct window; beyond 5s → late data side output</td>
<td>Side output logged; can be manually replayed into DLQ for reprocessing</td>
</tr>
<tr>
<td><strong>Missing logs</strong> (log pipeline down)</td>
<td>LogsAgent returns empty findings</td>
<td>Confidence score weighted down by missing signal; other agents' evidence still used</td>
<td>RCA notes "log data unavailable"; HITL triggered if confidence drops below threshold</td>
</tr>
<tr>
<td><strong>LLM hallucination in RCA</strong></td>
<td>Pydantic validation of structured output schema</td>
<td>Invalid structured output raises ValidationError; agent retries with clarification prompt</td>
<td>After 3 retries: RCA flagged as "unvalidated"; HITL required before remediation</td>
</tr>
<tr>
<td><strong>Concurrent incidents</strong> (10+ services fail simultaneously)</td>
<td>MAX_CONCURRENT_INCIDENTS=10 semaphore</td>
<td>Incidents queue in Redis; processed FIFO by priority (CRITICAL first)</td>
<td>Backpressure propagated to Kafka consumer via pausing topic polling</td>
</tr>
<tr>
<td><strong>Very large incident</strong> (10,000+ log events)</td>
<td>Context size check before LLM call</td>
<td>Agent samples top-N most frequent/severe events; logs summary statistics</td>
<td>Full event list stored in PostgreSQL; LLM sees curated sample with representative data</td>
</tr>
<tr>
<td><strong>Repeated incident</strong> (same service fails weekly)</td>
<td>Historical incident retrieval — similarity score > 0.95</td>
<td>RCA includes "This matches INC-XXXX exactly"; remediation reuses proven runbook</td>
<td>Confidence score boosted when historical match is strong</td>
</tr>
<tr>
<td><strong>Checkpoint recovery</strong></td>
<td>API restart / crash mid-workflow</td>
<td>LangGraph MemorySaver persists state to Redis after each node</td>
<td>On restart: workflow resumes from last completed node; no re-analysis</td>
</tr>
<tr>
<td><strong>Late-arriving deployment event</strong></td>
<td>DeploymentAgent checks events up to 30 min before incident</td>
<td>Extended time window for deployment correlation vs. 5-min Flink window</td>
<td>DeploymentAgent runs independently in LangGraph; not limited by Flink window</td>
</tr>
</tbody>
</table>

---

## 18. Design Decisions

<details>
<summary><strong>View all architectural decision records</strong></summary>

<table>
<thead>
<tr>
<th>Decision</th>
<th>Choice Made</th>
<th>Primary Reason</th>
<th>Key Trade-off</th>
<th>What We'd Do At 10× Scale</th>
</tr>
</thead>
<tbody>
<tr>
<td>Streaming processor</td>
<td>Apache Flink</td>
<td>Sub-second latency + native CEP + exactly-once with Kafka</td>
<td>Higher operational complexity than Kafka Streams</td>
<td>Same — Flink scales to millions of events/sec natively</td>
</tr>
<tr>
<td>Workflow engine</td>
<td>LangGraph</td>
<td>Stateful cyclic graphs, HITL interrupts, MemorySaver checkpointing</td>
<td>Steeper learning curve than simple async code</td>
<td>Same — LangGraph's checkpoint + resume is production-critical</td>
</tr>
<tr>
<td>Vector store</td>
<td>pgvector (PostgreSQL)</td>
<td>Unified data model — one DB for relational + vectors. No extra infra.</td>
<td>Slower than purpose-built vector DBs at >10M vectors</td>
<td>Migrate to Qdrant or Weaviate; keep PG for relational data</td>
</tr>
<tr>
<td>Agent parallelism</td>
<td>asyncio.gather with return_exceptions=True</td>
<td>Total latency = slowest agent, not sum. Partial failures don't block.</td>
<td>Harder to debug than sequential calls</td>
<td>Same pattern, add per-agent timeout with asyncio.wait_for</td>
</tr>
<tr>
<td>Idempotency mechanism</td>
<td>Redis SET NX with 24h TTL</td>
<td>Sub-millisecond check; atomic; TTL prevents key accumulation</td>
<td>Redis outage allows duplicate processing</td>
<td>Distributed lock with PostgreSQL advisory locks as fallback</td>
</tr>
<tr>
<td>Structured agent output</td>
<td>Pydantic model with_structured_output()</td>
<td>Eliminates JSON parsing errors; validation errors trigger retry</td>
<td>Slightly higher token usage for schema injection</td>
<td>Same — reliability > token cost for incident analysis</td>
</tr>
<tr>
<td>Human approval mechanism</td>
<td>Redis pubsub + WebSocket</td>
<td>Real-time; no polling; works with any frontend</td>
<td>Redis dependency for approval path</td>
<td>Add webhook fallback + SMS via Twilio for high-severity</td>
</tr>
<tr>
<td>Database migrations</td>
<td>Alembic (async)</td>
<td>Industry standard; supports offline/online modes; works with async SQLAlchemy</td>
<td>Migration must be run before API starts</td>
<td>Same — init container in K8s runs migrations before pods start</td>
</tr>
<tr>
<td>Configuration management</td>
<td>pydantic-settings with .env</td>
<td>Validated at startup; environment-aware; clear error messages on missing vars</td>
<td>Settings singleton makes testing require mocking</td>
<td>Same — fail-fast config validation is production-critical</td>
</tr>
<tr>
<td>Retry mechanism</td>
<td>tenacity</td>
<td>Battle-tested; supports exponential backoff + jitter + circuit breaker integration</td>
<td>Adds dependency; requires decorators on every external call</td>
<td>Same — jitter is critical to prevent thundering herd on LLM rate limits</td>
</tr>
</tbody>
</table>

</details>

---

## 19. Scalability

```mermaid
graph TB
    subgraph LB["Load Balancer"]
        NX[nginx / AWS ALB]
    end

    subgraph API["API Layer — Horizontal Scale"]
        A1[sre-copilot-api :8000]
        A2[sre-copilot-api :8001]
        A3[sre-copilot-api :8002]
    end

    subgraph KF["Kafka — Partition-Level Scale"]
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
    end

    subgraph FL["Flink — Task Parallelism"]
        T1[Task Slot 1]
        T2[Task Slot 2]
        T3[Task Slot 3]
    end

    subgraph ST["Storage — Vertical + Read Replicas"]
        PGP[(PG Primary)]
        PGR[(PG Read Replica)]
        RDC[(Redis Cluster\n3 shards)]
    end

    NX --> A1 & A2 & A3
    A1 & A2 & A3 -->|consumer group| KF
    KF --> FL
    A1 & A2 & A3 --> PGP
    A1 & A2 & A3 --> PGR
    A1 & A2 & A3 --> RDC
```

### Scaling Dimensions

| Component | Current | Scale Mechanism | Bottleneck |
|-----------|---------|-----------------|-----------|
| **API instances** | 1 | Add instances behind load balancer (stateless) | WebSocket sessions need sticky routing or Redis relay |
| **Kafka partitions** | 3 per topic | Increase partitions (requires consumer group rebalance) | Message ordering within service maintained by key |
| **Flink parallelism** | 1 task slot | `env.set_parallelism(N)` — matches partition count | Keyed state per service; linear scaling |
| **LangGraph workers** | Async within API | Separate worker pool (Celery/ARQ) for heavy workflows | LLM API rate limits; mitigation: multiple API keys |
| **PostgreSQL** | Single instance | Read replica for queries; PgBouncer for connection pooling | Write-heavy incident creation; mitigation: batch writes |
| **Vector search** | pgvector | Approximate nearest neighbor (HNSW index) already used | At >1M documents, migrate to Qdrant |

---

## 20. Security

### Authentication & Authorization

```python
# JWT-based API authentication (production)
# Every endpoint requires valid Bearer token
# Roles: viewer (GET only), operator (POST incidents), admin (approvals)
```

### Secrets Management

| Secret | Storage | Rotation |
|--------|---------|----------|
| `OPENAI_API_KEY` | `.env` locally; AWS Secrets Manager / Vault in prod | Monthly or on compromise |
| `DATABASE_URL` | Environment variable; never in code | On credential rotation |
| `LANGCHAIN_API_KEY` | Environment variable | Annually |
| `SLACK_BOT_TOKEN` | Environment variable | On token revocation |

> [!WARNING]
> Never commit `.env` to version control. The `.env.example` template uses placeholder values. Add `.env` to `.gitignore` (already done).

### Prompt Injection Protection

LLM inputs are constructed from structured data (JSON fields), not raw user text. User-controlled strings (service names, error messages) are:
1. Length-limited before injection into prompts
2. Treated as data, not instructions (placed in `<data>` XML tags or after system boundary)
3. Validated against a schema before use

### Audit Logging

Every API call, incident creation, agent invocation, and approval is logged with:
- Request ID (X-Request-ID header)
- Authenticated user (when auth enabled)
- Timestamp (UTC)
- Action + resource ID
- Result (success/failure)

Logs are structured JSON — suitable for ingestion into SIEM tools.

---

## 21. Performance

### Latency Targets

| Stage | Target P50 | Target P99 | Notes |
|-------|-----------|-----------|-------|
| Kafka ingestion → Flink | < 100ms | < 500ms | Network + deserialization |
| Flink window processing | < 5 min | < 5 min | Determined by window size |
| Incident context → LangGraph start | < 1s | < 3s | Consumer → workflow invocation |
| Parallel agent analysis | < 30s | < 90s | Bounded by slowest agent + LLM |
| End-to-end (alert → Slack) | < 3 min | < 8 min | Normal incidents; HITL adds wait time |

### LLM Optimization

- **Streaming responses**: LangChain streaming enabled — first tokens reach logs within 1–2s while generation continues
- **Prompt caching**: System prompts are static; LLM provider caches prefixes (saves ~30% token cost)
- **Parallel agents**: 5 LLM calls run in parallel — total LLM time = max(individual latencies) not sum
- **Max token limits**: Each agent capped at 1024 output tokens; prevents runaway generation

### Bottlenecks

1. **LLM latency**: GPT-4.1 P99 latency ~15s per call. Mitigation: parallel calls, timeout, fallback to GPT-4o-mini for low-confidence agents.
2. **pgvector similarity search**: At >100K documents, HNSW index is needed (`CREATE INDEX ... USING hnsw`). Already configured in migrations.
3. **Redis pubsub**: Single-node Redis is the bottleneck for WebSocket fan-out. Mitigation: Redis Cluster with pub/sub routing.

---

## 22. Quick Start Guide

> [!NOTE]
> Prerequisites: Docker 24+, Docker Compose 2.20+, Python 3.12+, `make`

### 1. Clone and Configure

```bash
git clone https://github.com/your-org/ai-sre-copilot.git
cd ai-sre-copilot

# Copy environment template
cp .env.example .env

# Required: fill in your OpenAI API key
# Optional: LangSmith key for tracing (highly recommended)
nano .env
```

**Minimum required env vars:**
```bash
OPENAI_API_KEY=sk-...                # Required
APP_SECRET_KEY=your-32-char-secret   # Required
LANGCHAIN_API_KEY=ls__...            # Recommended
```

### 2. Start Infrastructure

```bash
# Start all infrastructure services (Kafka, Postgres, Redis, Flink, Prometheus, Grafana)
make dev

# Verify services are healthy (takes ~30 seconds for Kafka to initialize)
docker-compose ps
```

### 3. Initialize Database

```bash
# Install Python dependencies
make install

# Run database migrations
make migrate

# Seed vector store with runbooks and historical incidents
make seed-data
```

### 4. Start the API

```bash
# Start FastAPI with hot reload
make run

# API available at:
# http://localhost:8000       — API
# http://localhost:8000/docs  — Swagger UI
# http://localhost:8001/metrics — Prometheus metrics
```

### 5. Verify Health

```bash
curl http://localhost:8000/health/ready
# Expected: {"status": "ok", "checks": {"database": "ok", "redis": "ok", "kafka": "ok"}}
```

### 6. Simulate an Incident

```bash
# Publishes 21 events to Kafka simulating a payment-service deployment regression
make simulate-incident

# Watch the workflow execute in real-time
curl http://localhost:8000/api/v1/incidents  # list incidents
```

### 7. View Dashboards

| Dashboard | URL | Credentials |
|-----------|-----|-------------|
| **Grafana** | http://localhost:3000 | admin / admin |
| **Kafka UI** | http://localhost:8080 | none |
| **Flink UI** | http://localhost:8081 | none |
| **API Docs** | http://localhost:8000/docs | none |
| **LangSmith** | https://smith.langchain.com | your account |

---

## 23. Demo Walkthrough

### Scenario: Payment Service Deployment Regression

> *It's 2:14 AM. payment-service v2.3.1 was deployed 8 minutes ago. Database connection timeouts are spiking.*

#### Step 1: Events Flow into Kafka

```
T+0:00  CI/CD publishes to deployments topic:
        {"service": "payment-service", "version": "v2.3.1", "type": "deploy"}

T+0:08  Prometheus fires to alerts topic:
        {"alert": "HighLatency", "service": "payment-service", "severity": "HIGH",
         "value": "latency_p99=2500ms, threshold=500ms"}

T+0:09  10x log events on logs topic:
        {"level": "ERROR", "message": "Timeout waiting for DB connection",
         "service": "payment-service", "count_in_30s": 847}

T+0:10  Trace event on traces topic:
        {"trace_id": "abc123", "bottleneck_span": "payment-db.query", "duration_ms": 2400}
```

#### Step 2: Flink Correlates (T+5:00)

Flink's 5-minute tumbling window closes. For `payment-service`:
- `alert_count = 3`
- `error_count = 847`
- `deployment_detected = true` (within 10 minutes → `deployment_regression` CEP pattern fires)

Incident Enricher classifies severity as **CRITICAL** and publishes IncidentContext to `incidents` topic.

#### Step 3: LangGraph Workflow Begins (T+5:02)

```
[detect_incident_node]     ✓ severity=CRITICAL, service=payment-service
[collect_context_node]     ✓ 23 events found in Redis cache
[retrieve_historical_node] ✓ Found 2 similar incidents: INC-1203, INC-987
```

#### Step 4: Parallel Agent Analysis (T+5:05 – T+5:35)

All 6 agents run simultaneously:

```
MetricsAgent    → error_rate=12%, latency_p99=2500ms, memory_usage=89%  (28s)
LogsAgent       → error_pattern: "DBTimeoutError", 847 occurrences       (22s)
TraceAgent      → bottleneck: payment-db query span, p99=2400ms           (19s)
DeploymentAgent → v2.3.1 deployed 8min before incident, correlation=TRUE  (15s)
KubernetesAgent → 3 pod OOMKills, memory limit 512Mi hit                  (12s)
RunbookAgent    → "DB Connection Pool Exhaustion Runbook" (similarity=0.91) (8s)
```

Total parallel time: 28s (slowest agent)

#### Step 5: Hypothesis Generation and Confidence Scoring

```
Hypothesis 1 (confidence=0.91): v2.3.1 changed connection pool size,
  causing pool exhaustion under load. OOMKills indicate memory leak.
  Evidence: deployment timing, DB timeout errors, OOM events.

Hypothesis 2 (confidence=0.71): Database server resource exhaustion
  unrelated to deployment. Evidence: DB query latency.
  Contradicted by: deployment timing correlation.

Final confidence_score: 0.89 → AUTO-APPROVE threshold met
```

#### Step 6: Generated RCA

```markdown
# Root Cause Analysis: payment-service Latency Incident
**Incident ID:** INC-5821  
**Severity:** CRITICAL  
**Confidence:** 89%  
**Generated:** 2024-11-27T02:19:44Z

## Root Cause

payment-service v2.3.1 (deployed 2024-11-27T02:06:12Z) introduced a 
configuration change that reduced the database connection pool size from 
50 to 10 connections. Under production load (~2,400 RPM), the pool was 
exhausted within 5 minutes, causing all new database requests to timeout 
after the 500ms connection acquisition timeout.

## Contributing Factors

1. Connection pool size reduced in v2.3.1 config (primary cause)
2. No load testing performed against production traffic patterns
3. Missing alert for connection pool saturation (< 5% headroom)
4. Memory limit 512Mi insufficient for v2.3.1 (caused 3 OOMKills)

## Timeline

- 02:06:12 — payment-service v2.3.1 deployed
- 02:11:43 — First DBTimeoutError logged
- 02:13:59 — error_rate crosses 5% threshold, latency_p99 = 1200ms
- 02:14:22 — AlertManager fires HighLatency (p99 > 500ms)
- 02:14:30 — KubernetesAgent detects first OOMKill
- 02:19:44 — RCA generated, remediation proposed

## Remediation Plan

1. [IMMEDIATE] Rollback payment-service to v2.3.2: `kubectl rollout undo deployment/payment-service`
2. [IMMEDIATE] Increase connection pool size: `DB_POOL_SIZE=50` in v2.3.1 config
3. [SHORT-TERM] Add memory limit alert: alert when pool < 20% headroom
4. [LONG-TERM] Add connection pool saturation to deployment smoke tests

## Impact

~2,400 payment requests failed during the 8-minute window (02:14 – 02:22).
Estimated revenue impact: $18,400 (based on $7.67 average transaction value).
```

#### Step 7: Notifications

Slack message arrives in `#incidents`:
```
🚨 CRITICAL Incident Detected | INC-5821
Service: payment-service | Confidence: 89%
Root Cause: DB connection pool exhausted by v2.3.1 config change
Remediation: Rollback + pool size fix | ✅ Auto-approved (confidence ≥ 80%)
→ Full RCA: https://your-app/incidents/5821
→ Jira: SRE-4821 created
```

**Total time from alert to RCA: 5 minutes 22 seconds.**

---

## 24. Future Improvements

### Self-Healing Autonomous Remediation

The remediation plan is currently generated for human execution. The next step: execute `kubectl rollout undo` automatically when:
- Confidence > 90%
- Risk level is LOW
- Rollback command is present in the plan
- Safety guardrails pass (no weekend deploys, no active maintenance window)

### GraphRAG Knowledge Graph

Replace flat vector search with a knowledge graph (Neo4j or KuzuDB) where services, incidents, deployments, and runbooks are nodes with typed relationships:
```
(payment-service) -[EXPERIENCED]-> (INC-1203)
(INC-1203) -[ROOT_CAUSED_BY]-> (DB Connection Pool)
(DB Connection Pool) -[RESOLVED_BY]-> (Runbook: Pool Exhaustion)
```
GraphRAG traverses relationships — finding not just similar incidents but *why* they were similar.

### Model Routing

Different agents need different capabilities:
- **RCAAgent**: GPT-4.1 (complex multi-step reasoning)
- **LogsAgent**: GPT-4o-mini (pattern matching in large text, cost-sensitive)
- **RunbookAgent**: Embedding model only (no generation)
- **Fast triage**: Claude Haiku (sub-second response for initial classification)

### MCP (Model Context Protocol) Integration

Expose real Prometheus, Kubernetes API, and log search as MCP servers. Agents use MCP tool calls instead of mock implementations — enabling live data analysis without custom tool wrappers.

### Kubernetes Operator

Package the entire system as a Kubernetes operator:
```yaml
apiVersion: sre.ai/v1
kind: SRECopilot
metadata:
  name: production-copilot
spec:
  kafkaBootstrapServers: kafka.monitoring:9092
  llmModel: gpt-4.1
  confidenceThreshold: 0.75
  hitlEnabled: true
```

### Continuous Learning

After an incident resolves, store the engineer's corrections and final validated RCA back into the vector store. Over time, the system learns from every incident it investigates. Similar incidents produce more accurate hypotheses because the evidence base grows.

### Cost Optimization via Model Tiering

Route to cheaper models first:
1. GPT-4o-mini for initial triage (classify severity, detect service)
2. GPT-4.1 only for RCA synthesis and hypothesis generation
3. Cache embeddings aggressively (runbooks don't change often)

At scale (100+ incidents/day), this reduces LLM costs by ~60% with <5% accuracy impact.

---

<div align="center">

---

**Built with production engineering discipline.**  
*Designed for engineers who've been paged at 3 AM and want a system that thinks with them.*

[![Star on GitHub](https://img.shields.io/github/stars/your-org/ai-sre-copilot?style=social)](https://github.com/your-org/ai-sre-copilot)

</div>

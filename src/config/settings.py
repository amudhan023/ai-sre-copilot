"""Centralized settings management using pydantic-settings.

All configuration is loaded from environment variables (or .env file).
Validated at startup — missing required values fail fast.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    env: Literal["development", "staging", "production"] = "development"
    debug: bool = False
    secret_key: str = Field(min_length=32)
    log_level: str = "INFO"

    model_config = SettingsConfigDict(env_prefix="APP_", env_file=".env", extra="ignore")


class OpenAISettings(BaseSettings):
    api_key: str = Field(alias="OPENAI_API_KEY")
    model: str = Field(default="gpt-4.1", alias="OPENAI_MODEL")
    embedding_model: str = Field(default="text-embedding-3-small", alias="OPENAI_EMBEDDING_MODEL")
    max_tokens: int = Field(default=4096, alias="OPENAI_MAX_TOKENS")
    temperature: float = Field(default=0.1, alias="OPENAI_TEMPERATURE")

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class LangSmithSettings(BaseSettings):
    tracing_v2: bool = Field(default=True, alias="LANGCHAIN_TRACING_V2")
    endpoint: str = Field(default="https://api.smith.langchain.com", alias="LANGCHAIN_ENDPOINT")
    api_key: str = Field(default="", alias="LANGCHAIN_API_KEY")
    project: str = Field(default="ai-sre-copilot", alias="LANGCHAIN_PROJECT")

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class DatabaseSettings(BaseSettings):
    url: str = Field(alias="DATABASE_URL")
    pool_size: int = 10
    max_overflow: int = 20
    pool_timeout: int = 30
    echo: bool = False

    model_config = SettingsConfigDict(env_prefix="DB_", env_file=".env", extra="ignore")

    @field_validator("url", mode="before")
    @classmethod
    def assemble_url(cls, v: str) -> str:
        if not v:
            raise ValueError("DATABASE_URL must be set")
        return v


class RedisSettings(BaseSettings):
    url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")
    max_connections: int = 20
    decode_responses: bool = True

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class KafkaSettings(BaseSettings):
    bootstrap_servers: str = Field(default="localhost:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    group_id: str = Field(default="sre-copilot-group", alias="KAFKA_GROUP_ID")
    # Topics
    topic_alerts: str = Field(default="alerts", alias="KAFKA_TOPIC_ALERTS")
    topic_logs: str = Field(default="logs", alias="KAFKA_TOPIC_LOGS")
    topic_metrics: str = Field(default="metrics", alias="KAFKA_TOPIC_METRICS")
    topic_traces: str = Field(default="traces", alias="KAFKA_TOPIC_TRACES")
    topic_deployments: str = Field(default="deployments", alias="KAFKA_TOPIC_DEPLOYMENTS")
    topic_k8s_events: str = Field(default="kubernetes-events", alias="KAFKA_TOPIC_K8S_EVENTS")
    topic_incidents: str = Field(default="incidents", alias="KAFKA_TOPIC_INCIDENTS")
    # Consumer config
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    session_timeout_ms: int = 30000
    heartbeat_interval_ms: int = 10000

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def all_topics(self) -> list[str]:
        return [
            self.topic_alerts,
            self.topic_logs,
            self.topic_metrics,
            self.topic_traces,
            self.topic_deployments,
            self.topic_k8s_events,
        ]


class VectorStoreSettings(BaseSettings):
    store_type: Literal["pgvector", "chroma"] = Field(
        default="pgvector", alias="VECTOR_STORE_TYPE"
    )
    chroma_host: str = Field(default="localhost", alias="CHROMA_HOST")
    chroma_port: int = Field(default=8000, alias="CHROMA_PORT")
    collection_name: str = "sre_incidents"
    embedding_dimension: int = 1536

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class ObservabilitySettings(BaseSettings):
    otlp_endpoint: str = Field(
        default="http://localhost:4317", alias="OTEL_EXPORTER_OTLP_ENDPOINT"
    )
    service_name: str = Field(default="ai-sre-copilot", alias="OTEL_SERVICE_NAME")
    prometheus_port: int = Field(default=8001, alias="PROMETHEUS_PORT")

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class SlackSettings(BaseSettings):
    bot_token: str = Field(default="", alias="SLACK_BOT_TOKEN")
    channel_incidents: str = Field(default="#incidents", alias="SLACK_CHANNEL_INCIDENTS")
    channel_alerts: str = Field(default="#alerts", alias="SLACK_CHANNEL_ALERTS")
    enabled: bool = False

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @field_validator("enabled", mode="before")
    @classmethod
    def set_enabled(cls, v: bool, info: object) -> bool:
        return bool(v)


class JiraSettings(BaseSettings):
    url: str = Field(default="", alias="JIRA_URL")
    email: str = Field(default="", alias="JIRA_EMAIL")
    api_token: str = Field(default="", alias="JIRA_API_TOKEN")
    project_key: str = Field(default="SRE", alias="JIRA_PROJECT_KEY")
    enabled: bool = False

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class WorkflowSettings(BaseSettings):
    hitl_enabled: bool = Field(default=True, alias="HITL_ENABLED")
    hitl_approval_timeout: int = Field(default=300, alias="HITL_APPROVAL_TIMEOUT_SECONDS")
    incident_processing_timeout: int = Field(default=600, alias="INCIDENT_PROCESSING_TIMEOUT")
    max_concurrent_incidents: int = Field(default=10, alias="MAX_CONCURRENT_INCIDENTS")
    checkpoint_ttl: int = Field(default=86400, alias="WORKFLOW_CHECKPOINT_TTL")
    # Retry settings
    max_retries: int = 3
    retry_min_wait: float = 1.0
    retry_max_wait: float = 30.0
    # Circuit breaker
    cb_failure_threshold: int = Field(default=5, alias="CB_FAILURE_THRESHOLD")
    cb_recovery_timeout: int = Field(default=60, alias="CB_RECOVERY_TIMEOUT")

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


class Settings(BaseSettings):
    """Root settings object — compose all sub-settings here."""

    app: AppSettings = Field(default_factory=AppSettings)
    openai: OpenAISettings = Field(default_factory=OpenAISettings)
    langsmith: LangSmithSettings = Field(default_factory=LangSmithSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    vector_store: VectorStoreSettings = Field(default_factory=VectorStoreSettings)
    observability: ObservabilitySettings = Field(default_factory=ObservabilitySettings)
    slack: SlackSettings = Field(default_factory=SlackSettings)
    jira: JiraSettings = Field(default_factory=JiraSettings)
    workflow: WorkflowSettings = Field(default_factory=WorkflowSettings)

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return singleton settings instance — cached after first call."""
    return Settings()

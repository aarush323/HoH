"""Typed application configuration (Pydantic v2 ``BaseSettings``).

Every tunable is an environment variable; defaults are safe for the local
``docker-compose`` topology and contain **no real secrets**.  Placeholder
credentials (``dev-only-*``) are rejected when ``ENVIRONMENT=production``.

Usage::

    from src.core.config import get_settings

    settings = get_settings()

Tests may override the environment and call ``get_settings.cache_clear()``.
"""

from __future__ import annotations

import json
import ssl
from functools import lru_cache
from typing import Annotated, Any, Literal
from urllib.parse import quote

from pydantic import AliasChoices, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from src.domain.events import (
    TOPIC_DLQ,
    TOPIC_INTERVENTIONS,
    TOPIC_RISK_SCORED,
    TOPIC_TELEMETRY_RAW,
)

__all__ = ["Settings", "get_settings", "settings", "DEV_JWT_SECRET", "DEFAULT_REDIS_SSE_CHANNEL"]

#: Development-only placeholder. Never valid in production (enforced below).
DEV_JWT_SECRET = "dev-only-insecure-jwt-secret-change-me"
DEFAULT_REDIS_SSE_CHANNEL = "sse:live"

_DEFAULT_CORS_ORIGINS = [
    "http://localhost:3000",
    "http://localhost:5173",
]


def _postgres_url(url: str, driver: str | None = None) -> str:
    raw = url.strip()
    if "://" not in raw:
        return raw
    scheme, rest = raw.split("://", 1)
    if scheme not in {"postgres", "postgresql"} and not scheme.startswith("postgresql+"):
        return raw
    target = f"postgresql+{driver}" if driver else "postgresql"
    return f"{target}://{rest}"


class Settings(BaseSettings):
    """Single settings object for API, workers, migrator and scripts."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        env_ignore_empty=True,
        populate_by_name=True,
        validate_default=True,
    )

    # ------------------------------------------------------------------ app
    app_name: str = Field(default="Early Signal", max_length=64)
    app_version: str = Field(default="2.0.0", max_length=32)
    environment: Literal["development", "staging", "production", "test"] = Field(
        default="development",
        validation_alias=AliasChoices("ENVIRONMENT", "ENV"),
    )
    service_name: str = Field(default="early-signal", max_length=64)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_json: bool = True
    demo_mode: bool = Field(
        default=False,
        description="Allow synthetic/demo fallbacks where production would return 503.",
    )
    timezone: str = Field(default="Asia/Kolkata", max_length=64)
    seed_demo_users: bool = True

    # ------------------------------------------------------------------ api
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)
    api_workers: int = Field(default=1, ge=1, le=32)
    api_prefix: str = "/api"
    metrics_enabled: bool = True
    docs_enabled: bool = True
    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: list(_DEFAULT_CORS_ORIGINS)
    )
    cors_allow_credentials: bool = True
    startup_timeout_seconds: float = Field(default=5.0, gt=0, le=120)
    readiness_timeout_seconds: float = Field(default=2.0, gt=0, le=120)
    sse_keepalive_seconds: float = Field(default=15.0, gt=0, le=120)
    sse_max_clients: int = Field(default=500, ge=1)

    # ------------------------------------------------------ rate limiting
    # Guards auth + expensive mutation/What-If endpoints (HLD §5).
    rate_limit_enabled: bool = True
    rate_limit_default_per_minute: int = Field(default=300, ge=1)
    rate_limit_auth_per_minute: int = Field(default=10, ge=1)
    rate_limit_whatif_per_minute: int = Field(default=60, ge=1)

    # ----------------------------------------------------------- postgres
    postgres_host: str = "postgres"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_user: str = "early_signal"
    postgres_password: str = "early_signal"
    postgres_db: str = "early_signal"
    postgres_pool_size: int = Field(default=10, ge=1, le=200)
    postgres_max_overflow: int = Field(default=20, ge=0, le=200)
    postgres_pool_recycle_seconds: int = Field(default=1800, ge=60)
    postgres_connect_timeout_seconds: int = Field(default=10, ge=1)
    database_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices("DATABASE_URL", "POSTGRES_URL"),
        repr=False,
    )
    database_url_async: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "DATABASE_URL_ASYNC", "POSTGRES_URL_ASYNC", "ASYNC_DATABASE_URL"
        ),
        repr=False,
    )
    migrate_wait_timeout_seconds: int = Field(
        default=300,
        ge=1,
        validation_alias=AliasChoices(
            "MIGRATE_WAIT_TIMEOUT_SECONDS", "MIGRATE_WAIT_TIMEOUT"
        ),
    )
    seed_dev_password: str = Field(default="EarlySignal!123", repr=False)

    # ---------------------------------------------------------- cassandra
    cassandra_contact_points: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["cassandra"],
        validation_alias=AliasChoices("CASSANDRA_CONTACT_POINTS", "CASSANDRA_HOSTS"),
    )
    cassandra_port: int = Field(default=9042, ge=1, le=65535)
    cassandra_keyspace: str = Field(default="predelinquency", max_length=48)
    cassandra_username: str | None = None
    cassandra_password: str | None = None
    cassandra_connect_timeout_seconds: int = Field(default=10, ge=1)
    cassandra_request_timeout_seconds: int = Field(default=15, ge=1)
    # Production HA uses NetworkTopologyStrategy with RF=3 across racks. The
    # compose default stays SimpleStrategy RF=1 so a single node still works.
    cassandra_replication_strategy: Literal[
        "SimpleStrategy", "NetworkTopologyStrategy"
    ] = "SimpleStrategy"
    cassandra_replication_factor: int = Field(default=1, ge=1, le=5)
    cassandra_datacenter: str = Field(default="dc1", max_length=48)

    # --------------------------------------------------------------- kafka
    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_client_id: str = Field(default="early-signal", max_length=64)
    kafka_consumer_group: str = Field(default="early-signal-workers", max_length=128)
    kafka_group_prefix: str = Field(default="early-signal", max_length=64)
    kafka_auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    kafka_max_poll_records: int = Field(default=100, ge=1, le=5000)
    # Partitions in one poll batch processed concurrently. Each partition's
    # messages stay strictly ordered; this only bounds cross-partition fan-out.
    kafka_max_concurrent_batches: int = Field(default=8, ge=1, le=64)
    kafka_poll_timeout_ms: int = Field(default=1000, ge=100, le=60_000)
    kafka_session_timeout_ms: int = Field(default=30_000, ge=1000)
    kafka_max_poll_interval_ms: int = Field(default=300_000, ge=1000)
    kafka_fetch_max_bytes: int = Field(default=52_428_800, ge=1024)
    kafka_max_partition_fetch_bytes: int = Field(default=1_048_576, ge=1024)
    kafka_fetch_max_wait_ms: int = Field(default=500, ge=0, le=10_000)
    kafka_security_protocol: Literal[
        "PLAINTEXT", "SASL_PLAINTEXT", "SASL_SSL", "SSL"
    ] = "PLAINTEXT"
    kafka_sasl_mechanism: str | None = None
    kafka_sasl_username: str | None = None
    kafka_sasl_password: str | None = None
    # PEM CA bundle for SSL/SASL_SSL listeners (Strimzi mounts its cluster CA
    # into every client pod). Empty means the system trust store is used.
    kafka_ssl_ca_file: str | None = None
    kafka_topic_telemetry: str = TOPIC_TELEMETRY_RAW
    kafka_topic_risk_scored: str = TOPIC_RISK_SCORED
    kafka_topic_interventions: str = TOPIC_INTERVENTIONS
    kafka_topic_dlq: str = TOPIC_DLQ
    kafka_replication_factor: int = Field(default=1, ge=1, le=5)
    kafka_max_retry_attempts: int = Field(default=3, ge=1, le=20)
    kafka_retry_backoff_ms: int = Field(default=250, ge=10)
    kafka_retry_max_delay_ms: int = Field(default=5000, ge=10)
    kafka_poll_error_backoff_ms: int = Field(default=500, ge=10)
    kafka_poll_error_max_backoff_ms: int = Field(default=10_000, ge=10)
    kafka_consumer_reconnect_failures: int = Field(default=5, ge=1)
    kafka_producer_linger_ms: int = Field(default=10, ge=0, le=1000)
    kafka_producer_compression: Literal[
        "none", "gzip", "snappy", "lz4", "zstd"
    ] = "gzip"
    kafka_scoring_group_id: str = Field(default="scoring-worker", max_length=128)
    kafka_agent_group_id: str = Field(default="agent-worker", max_length=128)
    kafka_dispatch_group_id: str = Field(default="dispatch-worker", max_length=128)
    scoring_worker_health_port: int = Field(default=9101, ge=1, le=65535)
    agent_worker_health_port: int = Field(default=9102, ge=1, le=65535)
    dispatch_worker_health_port: int = Field(default=9103, ge=1, le=65535)

    # --------------------------------------------------------------- redis
    redis_url: str = "redis://redis:6379/0"
    redis_cache_ttl_seconds: int = Field(default=300, ge=1)
    redis_socket_connect_timeout_seconds: int = Field(default=5, ge=1)
    redis_socket_timeout_seconds: int = Field(default=10, ge=1)
    redis_sse_channel: str = Field(default=DEFAULT_REDIS_SSE_CHANNEL, max_length=64)
    redis_idempotency_ttl_seconds: int = Field(default=86_400, ge=60)
    redis_max_connections: int = Field(default=50, ge=1)

    # ----------------------------------------------------------- security
    jwt_secret: str = Field(default=DEV_JWT_SECRET, min_length=16)
    jwt_algorithm: Literal["HS256", "HS384", "HS512", "RS256"] = "HS256"
    jwt_expire_minutes: int = Field(default=60, ge=1, le=10080)
    jwt_refresh_expire_days: int = Field(default=7, ge=1, le=90)
    ws_token_expire_seconds: int = Field(
        default=300, ge=30, le=900, description="Short-lived voice-session token TTL."
    )
    password_reset_expire_minutes: int = Field(default=30, ge=5)

    # ----------------------------------------------------------------- llm
    groq_api_key: str | None = Field(default=None, repr=False)
    groq_model: str = Field(default="llama-3.3-70b-versatile", max_length=128)
    groq_asr_model: str = Field(default="whisper-large-v3-turbo", max_length=128)
    cerebras_api_key: str | None = Field(default=None, repr=False)
    cerebras_model: str = Field(default="llama3.1-70b", max_length=128)
    llm_timeout_seconds: float = Field(default=12.0, gt=0, le=120)
    llm_max_retries: int = Field(default=2, ge=0, le=10)
    llm_backoff_base_seconds: float = Field(default=0.4, gt=0, le=30)
    llm_temperature: float = Field(default=0.2, ge=0.0, le=2.0)
    llm_max_tokens: int = Field(default=1024, ge=64, le=8192)

    # -------------------------------------------------------- resilience
    circuit_breaker_failure_threshold: int = Field(default=5, ge=1, le=100)
    circuit_breaker_recovery_timeout_seconds: float = Field(default=30.0, gt=0, le=600)
    circuit_breaker_half_open_max_calls: int = Field(default=1, ge=1, le=20)
    connector_timeout_seconds: float = Field(default=15.0, gt=0, le=120)
    connector_max_retries: int = Field(default=2, ge=0, le=10)
    connector_backoff_base_seconds: float = Field(default=0.25, gt=0, le=30)
    connector_backoff_max_seconds: float = Field(default=2.0, gt=0, le=120)
    agent_workflow_timeout_seconds: float = Field(default=45.0, gt=0, le=600)
    ews_inference_max_concurrency: int = Field(default=8, ge=1, le=128)
    ews_inference_acquire_timeout_seconds: float = Field(default=5.0, gt=0, le=120)
    # Micro-batching: concurrent scoring requests are collected for a short
    # window and run as one batched pipeline pass (one SHAP call, one GRU
    # forward, one meta/calibration pass for the whole batch).
    inference_microbatch_enabled: bool = True
    inference_microbatch_window_ms: float = Field(default=15.0, gt=0, le=200)
    inference_microbatch_idle_ms: float = Field(default=2.0, gt=0, le=50)
    inference_microbatch_max_size: int = Field(default=32, ge=1, le=256)

    # ------------------------------------------- LangGraph checkpoint pool
    # Production checkpointer connections are pooled (never a single shared
    # connection), so concurrent API/worker resumptions don't serialise.
    langgraph_checkpoint_pool_min_size: int = Field(default=2, ge=1, le=50)
    langgraph_checkpoint_pool_max_size: int = Field(default=10, ge=1, le=100)

    # -------------------------------------------------------------- twilio
    twilio_enabled: bool = False
    twilio_account_sid: str | None = Field(default=None, repr=False)
    twilio_auth_token: str | None = Field(default=None, repr=False)
    twilio_whatsapp_from: str | None = "whatsapp:+14155238886"
    twilio_validate_signature: bool = True

    # --------------------------------------------------------------- email
    smtp_host: str | None = None
    smtp_port: int = Field(default=587, ge=1, le=65535)
    smtp_username: str | None = None
    smtp_password: str | None = Field(default=None, repr=False)
    smtp_use_tls: bool = True
    smtp_from_email: str = Field(
        default="no-reply@earlysignal.local",
        validation_alias=AliasChoices("SMTP_FROM_EMAIL", "EMAIL_FROM_ADDRESS"),
    )
    resend_api_key: str | None = Field(default=None, repr=False)
    resend_from_email: str = Field(
        default="Early Signal <no-reply@earlysignal.local>",
        validation_alias=AliasChoices("RESEND_FROM_EMAIL", "EMAIL_FROM_ADDRESS"),
    )

    # --------------------------------------------------------------- voice
    voice_enabled: bool = True
    voice_max_turns: int = Field(default=6, ge=1, le=20)
    voice_sample_rate_hz: int = Field(default=16_000, ge=8000, le=48_000)
    voice_eou_silence_ms: int = Field(default=650, ge=200, le=2000)
    voice_max_silence_seconds: int = Field(default=15, ge=5, le=60)
    tts_provider: Literal["edge", "null"] = "edge"
    tts_voice: str = Field(default="en-IN-NeerjaNeural", max_length=64)

    # ------------------------------------------------------------------ ews
    ews_model_version: str = Field(
        default="ews-v2.0.0",
        max_length=64,
        validation_alias=AliasChoices("EWS_MODEL_VERSION", "MODEL_VERSION"),
    )
    ews_artifact_dir: str = "artifacts"
    ews_report_path: str = Field(
        default="reports/metrics.json",
        validation_alias=AliasChoices("EWS_REPORT_PATH", "EWS_REPORT_DIR"),
    )
    ews_bundle_file: str = "bundle.joblib"
    ews_lgb_file: str = "lgb_model.txt"
    ews_seq_file: str = "seq_model.pt"
    # A manifest.json (hashes per artifact) is verified whenever present. In
    # production this flag makes its absence a hard startup failure.
    ews_require_artifact_manifest: bool = False
    ews_sequence_weeks: int = Field(default=12, ge=1, le=52)
    ews_high_threshold: float = Field(default=0.55, ge=0.0, le=1.0)
    ews_medium_threshold: float = Field(default=0.30, ge=0.0, le=1.0)
    ews_explain_seq_default: bool = True
    omp_num_threads: int = Field(default=1, ge=1, le=64)

    # --------------------------------------------------------------- replay
    replay_csv_path: str = "pipeline/pre_delinquency_dataset.csv"
    replay_rate_per_second: float = Field(default=20.0, gt=0)
    replay_batch_size: int = Field(default=100, ge=1, le=10_000)
    replay_limit: int = Field(default=0, ge=0)
    replay_customers: str = ""
    replay_held_out_customers: str = ""
    replay_held_out_count: int = Field(default=0, ge=0)
    replay_start_week: str = ""
    replay_end_week: str = ""
    replay_dedup_key: str = "replay:producer:sent"
    replay_dedup_ttl_seconds: int = Field(
        default=7 * 24 * 3600,
        ge=0,
        validation_alias=AliasChoices("REPLAY_DEDUP_TTL_SECONDS", "REPLAY_DEDUP_TTL"),
    )
    replay_no_dedup: bool = False
    replay_correlation_id: str = ""
    replay_log_every: int = Field(default=500, ge=1)

    # ----------------------------------------------------------- validators
    @field_validator("environment", mode="before")
    @classmethod
    def _normalise_environment(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        aliases = {
            "dev": "development",
            "stage": "staging",
            "prod": "production",
        }
        normalised = value.strip().lower()
        return aliases.get(normalised, normalised)

    @field_validator(
        "database_url",
        "database_url_async",
        "cassandra_username",
        "cassandra_password",
        "groq_api_key",
        "cerebras_api_key",
        "twilio_account_sid",
        "twilio_auth_token",
        "twilio_whatsapp_from",
        "smtp_host",
        "smtp_username",
        "smtp_password",
        "resend_api_key",
        "kafka_sasl_mechanism",
        "kafka_sasl_username",
        "kafka_sasl_password",
        "kafka_ssl_ca_file",
        mode="before",
    )
    @classmethod
    def _blank_to_none(cls, value: Any) -> Any:
        if isinstance(value, str):
            stripped = value.strip()
            return stripped or None
        return value

    @field_validator("cors_origins", "cassandra_contact_points", mode="before")
    @classmethod
    def _split_csv_or_json(cls, value: Any) -> Any:
        """Accept ``a,b,c`` (compose-friendly) or a JSON array."""
        if isinstance(value, str):
            raw = value.strip()
            if not raw:
                return []
            if raw.startswith("["):
                return json.loads(raw)
            return [item.strip() for item in raw.split(",") if item.strip()]
        return value

    @field_validator("cors_origins", mode="after")
    @classmethod
    def _normalise_cors_origins(cls, value: list[str]) -> list[str]:
        return [origin.strip().rstrip("/") for origin in value if origin.strip()]

    @field_validator("kafka_bootstrap_servers", "redis_url", "postgres_host")
    @classmethod
    def _require_non_empty(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("must be a non-empty connection target")
        return value.strip()

    @field_validator("ews_artifact_dir")
    @classmethod
    def _strip_path(cls, value: str) -> str:
        return value.strip().rstrip("/") or "."

    @field_validator("ews_report_path", mode="before")
    @classmethod
    def _normalise_report_path(cls, value: Any) -> Any:
        raw = str(value).strip()
        if not raw:
            return "reports/metrics.json"
        raw = raw.rstrip("/") or "/"
        if not raw.lower().endswith(".json"):
            raw = f"{raw}/metrics.json" if raw != "/" else "/metrics.json"
        return raw

    @model_validator(mode="after")
    def _thresholds_are_ordered(self) -> "Settings":
        if not 0.0 <= self.ews_medium_threshold <= self.ews_high_threshold <= 1.0:
            raise ValueError(
                "EWS_MEDIUM_THRESHOLD must be <= EWS_HIGH_THRESHOLD (both in [0, 1])"
            )
        if self.kafka_retry_max_delay_ms < self.kafka_retry_backoff_ms:
            raise ValueError(
                "KAFKA_RETRY_MAX_DELAY_MS must be >= KAFKA_RETRY_BACKOFF_MS"
            )
        if self.kafka_poll_error_max_backoff_ms < self.kafka_poll_error_backoff_ms:
            raise ValueError(
                "KAFKA_POLL_ERROR_MAX_BACKOFF_MS must be >= KAFKA_POLL_ERROR_BACKOFF_MS"
            )
        if self.connector_backoff_max_seconds < self.connector_backoff_base_seconds:
            raise ValueError(
                "CONNECTOR_BACKOFF_MAX_SECONDS must be >= CONNECTOR_BACKOFF_BASE_SECONDS"
            )
        if self.circuit_breaker_half_open_max_calls > self.circuit_breaker_failure_threshold:
            raise ValueError(
                "CIRCUIT_BREAKER_HALF_OPEN_MAX_CALLS must be <= CIRCUIT_BREAKER_FAILURE_THRESHOLD"
            )
        if (
            self.langgraph_checkpoint_pool_max_size
            < self.langgraph_checkpoint_pool_min_size
        ):
            raise ValueError(
                "LANGGRAPH_CHECKPOINT_POOL_MAX_SIZE must be >= "
                "LANGGRAPH_CHECKPOINT_POOL_MIN_SIZE"
            )
        if self.kafka_security_protocol.startswith("SASL"):
            if not self.kafka_sasl_username or not self.kafka_sasl_password:
                raise ValueError(
                    "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required "
                    f"when KAFKA_SECURITY_PROTOCOL={self.kafka_security_protocol}"
                )
        if self.jwt_algorithm == "RS256":
            if "PRIVATE KEY" not in self.jwt_secret:
                raise ValueError(
                    "JWT_SECRET must be a PEM private key when JWT_ALGORITHM=RS256"
                )
            try:
                from cryptography.hazmat.primitives import serialization

                serialization.load_pem_private_key(
                    self.jwt_secret.encode("utf-8"), password=None
                )
            except Exception as exc:
                raise ValueError(
                    "JWT_SECRET must be a valid PEM private key when JWT_ALGORITHM=RS256"
                ) from exc
        return self

    @model_validator(mode="after")
    def _production_hardening(self) -> "Settings":
        if self.is_production:
            if self.jwt_secret == DEV_JWT_SECRET:
                raise ValueError(
                    "JWT_SECRET must be set to a real secret when ENVIRONMENT=production"
                )
            if "*" in self.cors_origins:
                raise ValueError("wildcard CORS origin is not allowed in production")
            if self.demo_mode:
                raise ValueError("DEMO_MODE must be false in production")
            if self.seed_demo_users:
                raise ValueError("SEED_DEMO_USERS must be false in production")
        return self

    # ---------------------------------------------------------- properties
    @property
    def is_production(self) -> bool:
        """True for the hardened production profile."""
        return self.environment == "production"

    @property
    def is_development(self) -> bool:
        """True for local development and tests."""
        return self.environment in {"development", "test"}

    @property
    def cassandra_contact_point_list(self) -> list[str]:
        """Contact points as a list (empty entries removed)."""
        return [point for point in self.cassandra_contact_points if point]

    @property
    def postgres_dsn(self) -> str:
        """Plain libpq DSN (psycopg/psycopg2)."""
        if self.database_url:
            return _postgres_url(self.database_url)
        user = quote(self.postgres_user, safe="")
        password = quote(self.postgres_password, safe="")
        return (
            f"postgresql://{user}:{password}@"
            f"{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def postgres_dsn_psycopg(self) -> str:
        """SQLAlchemy URL using the psycopg (v3) driver."""
        return _postgres_url(self.postgres_dsn, "psycopg")

    @property
    def postgres_dsn_asyncpg(self) -> str:
        """SQLAlchemy async URL using asyncpg."""
        source = self.database_url_async or self.database_url or self.postgres_dsn
        return _postgres_url(source, "asyncpg")

    @property
    def postgres_dsn_psycopg2(self) -> str:
        """SQLAlchemy URL using the legacy psycopg2 driver."""
        return _postgres_url(self.postgres_dsn, "psycopg2")

    @property
    def email_provider(self) -> Literal["smtp", "resend", "simulated"]:
        """Effective email transport derived from configured credentials."""
        if self.resend_api_key:
            return "resend"
        if self.smtp_host:
            return "smtp"
        return "simulated"

    @property
    def kafka_broker_list(self) -> list[str]:
        """Bootstrap servers as a list."""
        return [broker.strip() for broker in self.kafka_bootstrap_servers.split(",") if broker.strip()]

    @property
    def kafka_producer_compression_type(self) -> str | None:
        """aiokafka ``compression_type`` value (``None`` disables compression)."""
        return None if self.kafka_producer_compression == "none" else self.kafka_producer_compression

    @property
    def kafka_security_kwargs(self) -> dict[str, Any]:
        """Client kwargs derived from Kafka security settings."""
        protocol = self.kafka_security_protocol
        kwargs: dict[str, Any] = {}
        if protocol != "PLAINTEXT":
            kwargs["security_protocol"] = protocol
        if protocol in {"SASL_PLAINTEXT", "SASL_SSL"}:
            kwargs["sasl_mechanism"] = self.kafka_sasl_mechanism or "PLAIN"
            kwargs["sasl_plain_username"] = self.kafka_sasl_username or ""
            kwargs["sasl_plain_password"] = self.kafka_sasl_password or ""
        if protocol in {"SSL", "SASL_SSL"}:
            kwargs["ssl_context"] = ssl.create_default_context(
                cafile=self.kafka_ssl_ca_file or None
            )
        return kwargs

    @property
    def kafka_topics(self) -> dict[str, str]:
        """Logical topic name -> configured physical topic name."""
        return {
            "telemetry": self.kafka_topic_telemetry,
            "risk_scored": self.kafka_topic_risk_scored,
            "interventions": self.kafka_topic_interventions,
            "dlq": self.kafka_topic_dlq,
        }

    @property
    def llm_configured(self) -> bool:
        """True when at least one hosted LLM provider has a key."""
        return bool(self.groq_api_key or self.cerebras_api_key)

    @property
    def ews_bundle_path(self) -> str:
        """Absolute-ish path to the bundle manifest."""
        return f"{self.ews_artifact_dir}/{self.ews_bundle_file}"

    def safe_summary(self) -> dict[str, Any]:
        """Non-secret configuration snapshot for logs and ``/api/ready``."""
        return {
            "app_name": self.app_name,
            "app_version": self.app_version,
            "environment": self.environment,
            "service_name": self.service_name,
            "demo_mode": self.demo_mode,
            "postgres_host": self.postgres_host,
            "postgres_port": self.postgres_port,
            "postgres_db": self.postgres_db,
            "cassandra_contact_points": self.cassandra_contact_point_list,
            "cassandra_keyspace": self.cassandra_keyspace,
            "kafka_bootstrap_servers": self.kafka_broker_list,
            "redis_url": self.redis_url.split("@")[-1],
            "llm_configured": self.llm_configured,
            "groq_model": self.groq_model,
            "cerebras_model": self.cerebras_model,
            "twilio_enabled": self.twilio_enabled,
            "email_provider": self.email_provider,
            "ews_model_version": self.ews_model_version,
            "cors_origins": list(self.cors_origins),
        }


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings singleton."""
    return Settings()


#: Convenience alias for modules that do not need cache invalidation.
settings: Settings = get_settings()

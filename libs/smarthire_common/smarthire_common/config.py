from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseServiceSettings(BaseSettings):
    """Settings every service has. Each service subclasses this and adds its own
    fields (e.g. database_url). Values come from environment variables
    (SERVICE_NAME, ENVIRONMENT, LOG_LEVEL) or a local .env file."""

    # extra="ignore": a shared .env may hold variables meant for other services
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str  # required: a service must say who it is
    environment: str = "local"  # local | test | production
    log_level: str = "INFO"

    # --- Token verification (smarthire_common.auth); only used by services that check JWTs ---
    jwks_url: str = "http://identity:8001/.well-known/jwks.json"
    jwt_issuer: str = "smarthire-identity"
    jwt_audience: str = "smarthire"

    # --- Events (Phase 7, back in design v3.0); only used by services that publish or consume ---
    kafka_bootstrap_servers: str = "kafka:19092"  # inside Compose; localhost:9092 from the host
    schema_registry_url: str = "http://schema-registry:8081"
    # Start the outbox relay / consumers with the app. Tests turn this off (no Kafka there)
    kafka_enabled: bool = True

    # --- Workflows (design v3.0): the orchestrator DEFINES every workflow; services start them by name
    # (smarthire_common.workflows) and run their own activities on `<service>-tq` (smarthire_common.activities)
    temporal_address: str = "temporal:7233"
    temporal_namespace: str = "default"
    temporal_enabled: bool = True  # connect + start the activity worker with the app; tests turn it off
    workflow_task_queue: str = "orchestrator-tq"  # where the orchestrator's workflow worker listens
    activity_task_queue: str = ""  # this service's own queue for its activities, e.g. "job-tq"
    temporal_payload_key_path: str = "/run/secrets/temporal/payload.key"  # AES-256 key (codec.py), `make keys`
    # Update-with-Start waits this long for the commit, then answers 503 STILL_PROCESSING; stays under the
    # gateway's 10 s read timeout (else the client sees a 504 although the work committed; Step T11)
    commit_wait_seconds: float = 7.0
    temporal_metrics_bind: str = "0.0.0.0:9464"  # the SDK's Prometheus metrics (Phase 13; scraped inside Compose)
    # Backpressure (Step 14.3): at most this many activities run at once in this worker; more wait in
    # Temporal's queue (visible as schedule-to-start latency) instead of overloading the DB or other services
    temporal_max_concurrent_activities: int = 20

    # --- Resource limits (Step 14.3): sum of all pools must stay under Postgres' max_connections ---
    db_pool_size: int = 5  # connections kept open per process
    db_max_overflow: int = 5  # extra connections under load (closed again afterwards)
    redis_timeout_seconds: float = 2.0  # connect + each command; a HUNG Redis must not hang requests

    # --- Tracing (Phase 13). Off by default so tests never try to reach Jaeger; Compose turns it on ---
    tracing_enabled: bool = False
    otlp_endpoint: str = "http://jaeger:4318/v1/traces"  # OTLP over HTTP (no grpcio dependency)

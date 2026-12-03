from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "notification"
    port: int = 8007
    database_url: str  # e.g. postgresql+asyncpg://<svc>_user:<pw>@postgres:5432/smarthire
    db_schema: str = "notification"  # the service's own Postgres schema (used by Alembic)
    smtp_host: str = "localhost"  # mailpit in Compose (catches every email, web UI on :8025)
    smtp_port: int = 1025
    smtp_from: str = "SmartHire <no-reply@smarthire.local>"
    redis_url: str = "redis://localhost:6379/0"  # token denylist + live push (pub/sub notifications:{user_id})
    identity_url: str = "http://identity:8001"  # where to send a user's email (internal read)
    sender_enabled: bool = True  # the background email sender; tests call send_due() themselves
    sender_interval_seconds: float = 2.0

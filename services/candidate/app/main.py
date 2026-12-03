from contextlib import asynccontextmanager

from fastapi import FastAPI
from smarthire_common.auth import JWKSClient, KeyProvider, close_auth, init_auth
from smarthire_common.background import stop_tasks
from smarthire_common.db import close_db, init_db
from smarthire_common.errors import register_exception_handlers
from smarthire_common.health import db_ping_check, health_router, register_readiness_check
from smarthire_common.logging import setup_logging
from smarthire_common.metrics import setup_metrics
from smarthire_common.middleware import RequestIdMiddleware
from smarthire_common.outbox import start_outbox_relay
from smarthire_common.redis import close_redis, init_redis, redis_ping_check
from smarthire_common.retention import start_retention
from smarthire_common.telemetry import flush_tracing, setup_tracing
from smarthire_common.workflows import start_activity_worker, workflow_starter

from app import maintenance
from app.api import candidates, internal
from app.config import Settings
from app.repositories.files import init_storage, storage_ping_check
from app.workflows.activities import CandidateActivities


def create_app(settings: Settings | None = None, *, key_provider: KeyProvider | None = None, workflows=None) -> FastAPI:
    """key_provider lets tests verify user tokens with a test key; tests pass a fake workflow starter."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db(settings.database_url, pool_size=settings.db_pool_size, max_overflow=settings.db_max_overflow)
        init_redis(settings.redis_url)  # the token denylist lives in Redis
        init_storage(
            settings.s3_endpoint,
            settings.s3_access_key,
            settings.s3_secret_key,
            bucket=settings.resumes_bucket,
            secure=settings.s3_secure,
            public_endpoint=settings.s3_public_endpoint,
        )
        # Verify tokens ourselves too (rule 7), with Identity's public keys from its JWKS endpoint
        init_auth(
            key_provider or JWKSClient(settings.jwks_url),
            issuer=settings.jwt_issuer,
            audience=settings.jwt_audience,
        )
        # Design v3.0: uploads start ResumeProcessingWorkflow by name; its steps on our data are our activities
        app.state.workflows = workflow_starter(settings, workflows)
        register_readiness_check("database", db_ping_check)
        # Without Redis we can't check revocation, and protected routes fail closed: not ready
        register_readiness_check("redis", redis_ping_check)
        register_readiness_check("storage", storage_ping_check)  # uploads need the bucket
        tasks = start_retention(maintenance.JOBS)  # E.14 clean-up, daily (Step 14.3b)
        # Our activities on candidate-tq (the parser container: resume-tq). Failures go to Kafka via the outbox
        tasks += start_activity_worker(settings, CandidateActivities(settings).all())
        if settings.kafka_enabled:
            tasks.append(start_outbox_relay(settings))
        yield
        await stop_tasks(*tasks)
        await app.state.workflows.aclose()
        await close_auth()
        await close_redis()
        await close_db()
        flush_tracing()  # send spans still queued for Jaeger

    app = FastAPI(title=settings.service_name, lifespan=lifespan)
    setup_tracing(settings, app)  # spans for requests, SQL, Redis, outgoing HTTP (no-op unless enabled)
    app.state.settings = settings  # routes read limits from here (e.g. max_resume_bytes)
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)  # GET /metrics + request count/latency
    app.include_router(candidates.router)
    app.include_router(internal.router)
    return app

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
from app.api import jobs
from app.config import Settings
from app.workflows.activities import JobActivities


def create_app(settings: Settings | None = None, *, key_provider: KeyProvider | None = None, workflows=None) -> FastAPI:
    """Tests pass a test key for user tokens and a fake workflow starter."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db(settings.database_url, pool_size=settings.db_pool_size, max_overflow=settings.db_max_overflow)
        init_redis(settings.redis_url)  # the token denylist lives in Redis
        # Verify tokens ourselves too (rule 7), with Identity's public keys from its JWKS endpoint
        init_auth(
            key_provider or JWKSClient(settings.jwks_url),
            issuer=settings.jwt_issuer,
            audience=settings.jwt_audience,
        )
        register_readiness_check("database", db_ping_check)
        # Without Redis we can't check revocation, and protected routes fail closed: not ready
        register_readiness_check("redis", redis_ping_check)
        # Design v3.0: publishing and closing are the orchestrator's workflows, started here by name; their
        # steps on our data are our activities (job-tq). JobReady / JobPublishFailed leave via the outbox
        app.state.workflows = workflow_starter(settings, workflows)
        tasks = start_retention(maintenance.JOBS)  # E.14 clean-up, daily (Step 14.3b)
        tasks += start_activity_worker(settings, JobActivities().all())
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
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)  # GET /metrics + request count/latency
    app.include_router(jobs.router)
    return app

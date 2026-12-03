"""notification (design v3.0, Review 2): turns events from Kafka into in-app notifications and emails.

    consumer (group notification)   events -> in-app rows (pushed live) + QUEUED email rows
    sender loop                     QUEUED emails -> SMTP, with retries, backoff and a circuit breaker
    public API                      GET /notifications, read marks, SSE stream (app/api/notifications.py)"""

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from smarthire_common.auth import JWKSClient, KeyProvider, close_auth, init_auth
from smarthire_common.background import stop_tasks
from smarthire_common.db import close_db, init_db
from smarthire_common.errors import register_exception_handlers
from smarthire_common.health import db_ping_check, health_router, register_readiness_check
from smarthire_common.kafka import start_consumer
from smarthire_common.logging import setup_logging
from smarthire_common.metrics import setup_metrics
from smarthire_common.middleware import RequestIdMiddleware
from smarthire_common.outbox import start_outbox_relay
from smarthire_common.redis import close_redis, init_redis, redis_ping_check
from smarthire_common.retention import start_retention
from smarthire_common.telemetry import flush_tracing, setup_tracing

from app import maintenance
from app.api import notifications
from app.config import Settings
from app.events.handlers import CONSUMER_NAME, TOPICS, build_handlers
from app.repositories.identity import IdentityClient
from app.services import templates
from app.services.sending import run_sender, smtp_mailer


def create_app(settings: Settings | None = None, *, key_provider: KeyProvider | None = None, mailer=None,
               identity=None) -> FastAPI:
    """Tests pass a test key, a fake mailer and a fake Identity client."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)
    templates.load()  # a broken template file stops the service here, not at the first email

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_db(settings.database_url, pool_size=settings.db_pool_size, max_overflow=settings.db_max_overflow)
        init_redis(settings.redis_url)  # token denylist + the live push channel
        init_auth(key_provider or JWKSClient(settings.jwks_url), issuer=settings.jwt_issuer, audience=settings.jwt_audience)
        register_readiness_check("database", db_ping_check)
        register_readiness_check("redis", redis_ping_check)
        app.state.identity = identity or IdentityClient(settings.identity_url)
        tasks = start_retention(maintenance.JOBS)  # E.14 clean-up (Step 14.3b)
        if settings.sender_enabled:
            tasks.append(asyncio.create_task(run_sender(app.state.mailer, settings.sender_interval_seconds),
                                             name="email-sender"))
        if settings.kafka_enabled:  # Kafka is not a readiness check: the API keeps answering while it is down
            tasks.append(start_consumer(settings, name=CONSUMER_NAME, topics=TOPICS,
                                        handlers=build_handlers(app.state.identity)))
            tasks.append(start_outbox_relay(settings))  # SystemFailure for emails that could never be sent
        yield
        await stop_tasks(*tasks)
        if identity is None:
            await app.state.identity.aclose()
        await close_auth()
        await close_redis()
        await close_db()
        flush_tracing()  # send spans still queued for Jaeger

    app = FastAPI(title=settings.service_name, lifespan=lifespan)
    setup_tracing(settings, app)
    app.state.settings = settings
    app.state.mailer = mailer or smtp_mailer(settings.smtp_host, settings.smtp_port, settings.smtp_from)
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)
    app.include_router(notifications.router)
    return app

"""ai_assistant (Phase 16): a recruiter assistant and a candidate guidance assistant that stream answers,
never block hiring flows, and only ever see what the asking user may see.

Online path: POST /assistant/recruiter|candidate, streamed over SSE. Offline path: POST /assistant/jobs, run by
the orchestrator's AssistantRankingWorkflow (started by name; its steps are our activities on assistant-tq).
Degraded path: the model's circuit breaker opens -> fast 503, except
score explanations, which are answered from the Scoring breakdown without the model."""

from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from smarthire_common.auth import JWKSClient, KeyProvider, close_auth, init_auth
from smarthire_common.background import stop_tasks
from smarthire_common.breaker import CircuitBreaker
from smarthire_common.errors import register_exception_handlers
from smarthire_common.health import health_router, register_readiness_check
from smarthire_common.logging import setup_logging
from smarthire_common.metrics import setup_metrics
from smarthire_common.middleware import RequestIdMiddleware
from smarthire_common.mongo import close_mongo, init_mongo, mongo_ping_check
from smarthire_common.mongo_outbox import ensure_outbox_indexes, start_mongo_outbox_relay
from smarthire_common.redis import close_redis, init_redis, redis_ping_check
from smarthire_common.retention import mongo_outbox_job, start_retention
from smarthire_common.telemetry import flush_tracing, setup_tracing
from smarthire_common.workflows import start_activity_worker, workflow_starter

from app.api import assistant
from app.config import Settings
from app.graphs.agents import build
from app.repositories import conversations
from app.services.llm import LLM, Guarded, make_llm
from app.workflows.activities import AssistantActivities

SERVICES = ("job", "enrichment", "candidate", "application", "scoring", "semantic")


def create_app(settings: Settings | None = None, *, key_provider: KeyProvider | None = None,
               llm: LLM | None = None, workflows=None, transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    """Tests pass a test key, a fake model, a fake workflow starter and a fake transport for the other services."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        init_mongo(settings.mongo_url, settings.mongo_database)
        await conversations.ensure_indexes()
        await ensure_outbox_indexes()  # AssistantQueryCompleted leaves through the Mongo outbox (design v3.0)
        register_readiness_check("mongo", mongo_ping_check)
        init_redis(settings.redis_url)
        register_readiness_check("redis", redis_ping_check)  # the model is NOT a readiness check: degraded != down
        init_auth(key_provider or JWKSClient(settings.jwks_url), issuer=settings.jwt_issuer,
                  audience=settings.jwt_audience)
        app.state.settings = settings
        app.state.llm = Guarded(llm or make_llm(settings),
                                CircuitBreaker(settings.llm_breaker_failures, settings.llm_breaker_reset_seconds))
        app.state.graphs = {"recruiter": build("recruiter"), "candidate": build("candidate")}
        app.state.http = httpx.AsyncClient(timeout=settings.tool_timeout_seconds, transport=transport)
        app.state.urls = {name: getattr(settings, f"{name}_url").rstrip("/") for name in SERVICES}
        app.state.workflows = workflow_starter(settings, workflows)  # ranking jobs: AssistantRankingWorkflow
        tasks = start_retention([mongo_outbox_job()])  # published outbox documents (E.14)
        tasks += start_activity_worker(settings, AssistantActivities(app.state).all())
        if settings.kafka_enabled:
            tasks.append(start_mongo_outbox_relay(settings))
        yield
        await stop_tasks(*tasks)
        await app.state.workflows.aclose()
        await app.state.http.aclose()
        await close_auth()
        await close_redis()
        await close_mongo()
        flush_tracing()  # send spans still queued for Jaeger

    app = FastAPI(title=settings.service_name, lifespan=lifespan)
    setup_tracing(settings, app)  # spans for requests, Mongo, Redis, outgoing HTTP (no-op unless enabled)
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)  # GET /metrics + request count/latency, plus app/metrics.py
    app.include_router(assistant.router)
    return app

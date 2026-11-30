"""semantic_index (Phase 15): jobs and resumes as vectors in Qdrant, searchable by meaning.

Vectors are written by workflow steps (the orchestrator calls /internal/*, design v2.1): a job when it is
published, a resume when it is parsed. Recruiters rank applicants and the AI assistant retrieves context
through /semantic/* (the user's token)."""

from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from smarthire_common.auth import JWKSClient, KeyProvider, close_auth, init_auth
from smarthire_common.errors import register_exception_handlers
from smarthire_common.health import health_router, register_readiness_check
from smarthire_common.logging import setup_logging
from smarthire_common.metrics import setup_metrics
from smarthire_common.middleware import RequestIdMiddleware
from smarthire_common.redis import close_redis, init_redis, redis_ping_check
from smarthire_common.service_auth import close_service_auth, init_service_auth
from smarthire_common.telemetry import flush_tracing, setup_tracing

from app.api import internal, semantic
from app.config import Settings
from app.repositories import peers, vectors
from app.services.embedding import Embedder, init_embedder, make_embedder


def create_app(settings: Settings | None = None, *, key_provider: KeyProvider | None = None,
               service_key_provider: KeyProvider | None = None, embedder: Embedder | None = None,
               transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    """Tests pass test keys, a hash embedder and a fake transport for the peer services."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        embedder_ = embedder or make_embedder(settings)  # the local model loads (first start: downloads) here
        init_embedder(embedder_)
        vectors.init_qdrant(settings.qdrant_url)
        # Before serving anything: the collections must exist with the model's vector size
        await vectors.ensure_collections(embedder_.size)
        register_readiness_check("qdrant", vectors.qdrant_ping_check)
        init_redis(settings.redis_url)  # the token denylist
        register_readiness_check("redis", redis_ping_check)
        init_auth(key_provider or JWKSClient(settings.jwks_url), issuer=settings.jwt_issuer,
                  audience=settings.jwt_audience)
        init_service_auth(service_key_provider or JWKSClient(settings.orchestrator_jwks_url))
        peers.init_peers(settings.candidate_url, settings.application_url, transport=transport)
        yield
        await peers.close_peers()
        await close_service_auth()
        await close_auth()
        await close_redis()
        await vectors.close_qdrant()
        flush_tracing()  # send spans still queued for Jaeger

    app = FastAPI(title=settings.service_name, lifespan=lifespan)
    setup_tracing(settings, app)  # spans for requests and outgoing HTTP (Qdrant's REST API too)
    app.state.settings = settings
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)  # GET /metrics + request count/latency
    app.include_router(semantic.router)
    app.include_router(internal.router)
    return app

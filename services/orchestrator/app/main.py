"""orchestrator (design v3.0): the one place every workflow is DEFINED and run.

Services start workflows by name with their own Temporal client (smarthire_common.workflows); every step
is a named activity that runs in the service owning the data, on that service's task queue. The
orchestrator owns no data, holds no business rules and serves no API besides health and metrics: it only
decides what happens next, and makes sure it does happen."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from smarthire_common.background import stop_tasks
from smarthire_common.codec import converter_from
from smarthire_common.errors import register_exception_handlers
from smarthire_common.health import health_router, register_readiness_check
from smarthire_common.logging import setup_logging
from smarthire_common.metrics import setup_metrics
from smarthire_common.middleware import RequestIdMiddleware
from smarthire_common.telemetry import flush_tracing, setup_tracing
from smarthire_common.temporal import start_worker

from app.config import Settings
from app.workflows import WORKFLOWS


def create_app(settings: Settings | None = None) -> FastAPI:
    """The worker connects in the background (and keeps retrying), so the app starts even while Temporal
    is down; readiness says whether the worker is running."""
    settings = settings or Settings()
    setup_logging(settings.service_name, settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        tasks = []
        if settings.temporal_enabled:
            tasks = [start_worker(settings, task_queue=settings.workflow_task_queue, workflows=WORKFLOWS,
                                  data_converter=converter_from(settings))]

        async def worker_check() -> None:
            if not tasks or tasks[0].done():
                raise RuntimeError("the workflow worker is not running")

        register_readiness_check("temporal", worker_check)
        yield
        await stop_tasks(*tasks)
        flush_tracing()

    app = FastAPI(title=settings.service_name, lifespan=lifespan)
    setup_tracing(settings, app)
    app.state.settings = settings
    app.add_middleware(RequestIdMiddleware)
    register_exception_handlers(app)
    app.include_router(health_router)
    setup_metrics(app)
    return app

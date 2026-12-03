"""Activities (design v3.0, Review 2): every workflow step is a NAMED activity that runs inside the
service owning the data, on that service's task queue (`<service>-tq`). The orchestrator's workflows call
it by name only (`execute_activity("mark_ready", task_queue="job-tq")`); they never import service code.

    class JobActivities:
        @step("mark_ready")
        async def mark_ready(self, job_id: str, version: int) -> dict: ...

    start_worker(settings, task_queue="job-tq", activities=[JobActivities().mark_ready, ...])

Contract of every step (unchanged from the v2.1 internal endpoints):
  - idempotent: Temporal may run it again after a timeout or a worker crash; pre-made ids, conditional
    updates and ON CONFLICT DO NOTHING make the second run give the first run's answer
  - a business "no" = an AppError with a 4xx status -> a NON-retryable error carrying status, code,
    message and details, which the workflow hands back to the caller unchanged
  - anything else (DB down, a bug) is raised as is -> Temporal retries it with the step's policy"""

import functools
import logging

from temporalio import activity
from temporalio.exceptions import ApplicationError

from smarthire_common.errors import AppError

log = logging.getLogger(__name__)

BUSINESS_ERROR = "BusinessError"  # ApplicationError.type of a business "no"
RETRYABLE_STATUSES = {408, 429}  # timeout / too many requests: worth trying again later


def business_answer(error: AppError) -> dict:
    """What travels back to the caller: the same fields an HTTP error body has."""
    return {"status": error.http_status, "code": error.code, "message": error.message, "details": error.details}


def step(name: str):
    """Make a coroutine (function or method) a Temporal activity named `name`, with the error contract above."""

    def decorate(fn):
        @functools.wraps(fn)  # keeps the signature and type hints: Temporal converts arguments with them
        async def run(*args, **kwargs):
            try:
                return await fn(*args, **kwargs)
            except AppError as err:
                if 400 <= err.http_status < 500 and err.http_status not in RETRYABLE_STATUSES:
                    raise ApplicationError(err.message, business_answer(err), type=BUSINESS_ERROR,
                                           non_retryable=True) from None
                raise

        return activity.defn(name=name)(run)

    return decorate


def as_app_error(err: ApplicationError) -> AppError:
    """The other way round, for callers that get a business error back (WorkflowStarter, test fakes)."""
    answer = err.details[0] if err.details else {}
    return AppError(answer.get("message") or str(err), code=answer.get("code"), http_status=answer.get("status", 409),
                    details=answer.get("details"))

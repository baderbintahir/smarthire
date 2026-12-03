"""Starting workflows BY NAME (design v3.0, Review 2): each service holds a Temporal client and starts the
orchestrator's workflows itself, naming the workflow type as a string. It never imports workflow code (that
lives in the orchestrator only), so no service depends on another's code.

    result = await workflows.run("ApplicationWorkflow", id=workflow_id("application", job_id, candidate_id),
                                 input={...})

Workflow-first writes (unchanged since v2.0): Update-with-Start starts the workflow (or attaches to the
running one with the same id) and waits for its `commit` update, whose activity is the DB transaction in
this same service. Every outcome maps to one answer for the caller:

    committed                                  the commit's result is returned
    a business rule said no                    the same AppError (status, code, message, details)
    Temporal can't be reached                  WorkflowsUnavailableError: nothing was started
    no answer within commit_wait_seconds       StillProcessingError: it may finish on its own
    the workflow already FINISHED              its stored commit answer (a retry after a lost answer),
                                               or 409 `duplicate` if that answer was another request's"""

import asyncio
import contextlib
import logging
from collections.abc import Callable
from datetime import timedelta

from temporalio.client import (
    Client,
    WithStartWorkflowOperation,
    WorkflowUpdateFailedError,
    WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from smarthire_common.activities import BUSINESS_ERROR, as_app_error
from smarthire_common.errors import AppError, StillProcessingError, WorkflowsUnavailableError
from smarthire_common.metrics import WORKFLOWS_STARTED

log = logging.getLogger(__name__)


class WorkflowStarter:
    def __init__(self, settings, *, client: Client | None = None) -> None:
        self._settings = settings
        self._client = client
        self._connecting: asyncio.Task | None = None

    def start(self) -> None:
        """Connect in the background (lifespan). Until connected, run() answers 503 WORKFLOWS_UNAVAILABLE:
        a service starts and serves reads while Temporal is down."""
        from smarthire_common import temporal
        from smarthire_common.codec import converter_from

        async def connect() -> None:
            self._client = await temporal.connect(self._settings, data_converter=converter_from(self._settings))

        self._connecting = asyncio.create_task(connect(), name="temporal-connect")

    async def aclose(self) -> None:
        if self._connecting is not None and not self._connecting.done():
            self._connecting.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._connecting

    async def run(self, workflow: str, *, id: str, input: dict, rerunnable: bool = False,
                  same_request: Callable[[dict, dict], bool] | None = None,
                  duplicate: tuple[str, str] = ("CONFLICT", "This was already done")) -> dict:
        """workflow: the type NAME. id: from workflow_ids.workflow_id (the natural key).
        rerunnable: the same id may run again after it finished (grant, revoke, grant the same role).
        same_request(input, stored_result): for a finished workflow, is its stored answer THIS request's?
        If not -> 409 with `duplicate` (code, message). None: every request with this id is the same one."""
        client = self._client
        if client is None:  # still connecting at startup, or Temporal down since then
            raise WorkflowsUnavailableError()
        operation = WithStartWorkflowOperation(
            workflow, input, id=id, task_queue=self._settings.workflow_task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,  # running -> attach to it
            # Finished -> don't run it again (answered from its history below), unless it failed or may rerun
            id_reuse_policy=(WorkflowIDReusePolicy.ALLOW_DUPLICATE if rerunnable
                             else WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY),
        )
        try:
            result = await client.execute_update_with_start_workflow(
                "commit", input, start_workflow_operation=operation, result_type=dict,
                # The SDK's own limit: asyncio.wait_for would leave the RPC dangling (spike finding)
                rpc_timeout=timedelta(seconds=self._settings.commit_wait_seconds),
            )
        except WorkflowAlreadyStartedError:
            await _consume(operation)
            return await self._answer_from_finished_workflow(client, id, input, same_request, duplicate)
        except WorkflowUpdateFailedError as err:
            cause = err.cause
            if isinstance(cause, ApplicationError) and cause.type == BUSINESS_ERROR and cause.details:
                raise as_app_error(cause) from None
            log.error("%s %s: commit failed unexpectedly: %s", workflow, id, cause)
            raise StillProcessingError() from None
        except WorkflowUpdateRPCTimeoutOrCancelledError:
            await _consume(operation)
            raise StillProcessingError() from None
        except RPCError as err:
            await _consume(operation)
            if err.status == RPCStatusCode.ALREADY_EXISTS:
                return await self._answer_from_finished_workflow(client, id, input, same_request, duplicate)
            if err.status == RPCStatusCode.UNAVAILABLE:
                raise WorkflowsUnavailableError() from None
            log.warning("%s %s: Temporal answered %s", workflow, id, err.status)
            raise StillProcessingError() from None
        WORKFLOWS_STARTED.labels(workflow).inc()
        return result

    @staticmethod
    async def _answer_from_finished_workflow(client: Client, workflow_id: str, request_input: dict,
                                             same_request, duplicate) -> dict:
        """It already ran to the end: answer what its commit answered then, without running its
        follow-ups a second time."""
        outcome = await client.get_workflow_handle(workflow_id).query("commit_outcome")
        if "error" in outcome:
            answer = outcome["error"]
            raise AppError(answer.get("message") or "Request refused", code=answer.get("code"),
                           http_status=answer.get("status", 409), details=answer.get("details"))
        if same_request is not None and not same_request(request_input, outcome["result"]):
            code, message = duplicate
            raise AppError(message, code=code, http_status=409)
        log.info("%s already finished: answered from its history", workflow_id)
        return outcome["result"]


async def _consume(operation: WithStartWorkflowOperation) -> None:
    """The SDK stores the same error on the operation's handle; read it, else asyncio logs
    "Future exception was never retrieved" (spike finding)."""
    with contextlib.suppress(Exception):
        await operation.workflow_handle()


def workflow_starter(settings, given: "WorkflowStarter | None" = None) -> "WorkflowStarter":
    """For a service's lifespan: the given starter (tests pass FakeWorkflows), else a real one, connecting
    in the background unless temporal_enabled is off."""
    if given is not None:
        return given
    starter = WorkflowStarter(settings)
    if settings.temporal_enabled:
        starter.start()
    return starter


def start_activity_worker(settings, activities: list) -> list[asyncio.Task]:
    """For a service's lifespan: run this service's activities on its own task queue (`activity_task_queue`),
    as a background task that reconnects by itself. Returns the tasks to stop on shutdown ([] in tests)."""
    if not settings.temporal_enabled:
        return []
    from smarthire_common.codec import converter_from
    from smarthire_common.temporal import start_worker

    return [start_worker(settings, task_queue=settings.activity_task_queue, activities=activities,
                         data_converter=converter_from(settings))]

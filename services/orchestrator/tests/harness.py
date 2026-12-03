"""Test harness for the orchestrator's workflows (design v3.0): a real local Temporal dev server (downloaded on
first use), the REAL workflows on their queue, FAKE activities registered under the real names on the real
service queues, and the real chassis WorkflowStarter, so every test starts workflows exactly like a service.

    async with running({"job-tq": [fakes.mark_ready, ...]}) as (starter, temporal):
        await starter.run("JobPublishingWorkflow", id=..., input=...)"""

import contextlib
import os

from smarthire_common.activities import BUSINESS_ERROR
from smarthire_common.codec import encrypted_converter
from smarthire_common.workflows import WorkflowStarter
from temporalio import activity
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.config import Settings
from app.workflows import WORKFLOWS


def fake(name: str):
    """A fake activity under the real activity name (the workflow only knows the name)."""
    return activity.defn(name=name)


def no(status: int, code: str, details=None) -> ApplicationError:
    """A business "no", exactly as a service's @step turns an AppError into one."""
    return ApplicationError(code, {"status": status, "code": code, "message": code, "details": details},
                            type=BUSINESS_ERROR, non_retryable=True)


@contextlib.asynccontextmanager
async def running(activities: dict[str, list], *, workflows=WORKFLOWS, commit_wait_seconds: float = 5):
    env = await WorkflowEnvironment.start_local(data_converter=encrypted_converter(os.urandom(32)))
    settings = Settings(temporal_enabled=False, commit_wait_seconds=commit_wait_seconds)
    try:
        async with contextlib.AsyncExitStack() as stack:
            await stack.enter_async_context(Worker(env.client, task_queue=settings.workflow_task_queue,
                                                   workflows=list(workflows)))
            for queue, functions in activities.items():  # one worker per service queue, like the services
                await stack.enter_async_context(Worker(env.client, task_queue=queue, activities=functions))
            yield WorkflowStarter(settings, client=env.client), env.client
    finally:
        await env.shutdown()

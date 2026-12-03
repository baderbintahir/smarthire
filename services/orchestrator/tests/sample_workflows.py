"""A minimal commit-first workflow for the orchestrator's own tests. Its own module because Temporal's
sandbox re-imports the module that defines a workflow, and test modules import pytest and friends."""

from temporalio import workflow

from app.workflows.base import COMMIT_RETRY, CommitFirst, step

THINGS = "things-tq"  # a fake service's task queue


@workflow.defn
class ThingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        await step("after_thing", THINGS, params["id"])
        return "DONE"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        return await self.run_commit(lambda: step("make_thing", THINGS, params, retry=COMMIT_RETRY))

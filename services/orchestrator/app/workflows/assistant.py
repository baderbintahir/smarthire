"""The AI assistant's workflow (Phase 16; usage is an event since design v3.0).

AssistantRankingWorkflow   id workflow_id("assistant-job", assistant job)
    commit: create_assistant_job (assistant-tq)  ->  rank_batch 0..n-1  ->  finish (order + summary)
    a batch that keeps failing for 30 minutes -> fail_assistant_job (status FAILED, the reason kept)"""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

from app.workflows.base import ASSISTANT, COMMIT_RETRY, CommitFirst, step

BATCH_LIMIT = timedelta(minutes=30)


@workflow.defn
class AssistantRankingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        job_id, batches = self.committed["id"], self.committed["batches"]
        try:
            for n in range(batches):  # one step per batch: progress is visible, a retry repeats one batch only
                await step("rank_batch", ASSISTANT, job_id, n, give_up_after=BATCH_LIMIT)
            await step("finish_assistant_job", ASSISTANT, job_id, timeout_seconds=120, give_up_after=BATCH_LIMIT)
        except ActivityError as err:
            await step("fail_assistant_job", ASSISTANT, job_id, str(err.cause or err))
            return "FAILED"
        return "SUCCEEDED"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        return await self.run_commit(lambda: step("create_assistant_job", ASSISTANT, params["job"], retry=COMMIT_RETRY))

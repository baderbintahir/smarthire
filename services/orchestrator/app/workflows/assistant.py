"""The AI assistant's actions (Phase 16).

AssistantUsageWorkflow     action "record-assistant-usage"   id assistant-usage-{message}
    commit: record_fact AssistantQueryCompleted (Analytics). Only workflows record facts (design v2.0), so the
    assistant asks for this one after each answer, in the background
AssistantRankingWorkflow   action "rank-applicants"          id assistant-job-{assistant job}
    commit: create the job document (Assistant)  ->  rank_batch 0..n-1  ->  finish (order + summary)
    a batch that keeps failing for 30 minutes -> fail_assistant_job (status FAILED, the reason kept)"""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError

from app.workflows.base import COMMIT_RETRY, CommitFirst, call

BATCH_LIMIT = timedelta(minutes=30)


@workflow.defn
class AssistantUsageWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        return "DONE" if await self.is_commit_accepted() else "REJECTED"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        info = workflow.info()
        fact = {"fact_id": f"{info.workflow_id}:{info.run_id}:AssistantQueryCompleted", "kind": "AssistantQueryCompleted",
                "occurred_at": workflow.now().isoformat(), "data": params}
        return await self.run_commit(lambda: call("record_fact AssistantQueryCompleted", "analytics", "POST",
                                                  "/internal/facts", fact, retry=COMMIT_RETRY))


@workflow.defn
class AssistantRankingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        job_id, batches = self.committed["id"], self.committed["batches"]
        base = f"/internal/assistant-jobs/{job_id}"
        try:
            for n in range(batches):  # one step per batch: progress is visible, a retry repeats one batch only
                await call(f"rank_batch {n}", "assistant", "POST", f"{base}/batches/{n}", give_up_after=BATCH_LIMIT)
            await call("finish_assistant_job", "assistant", "POST", f"{base}/finish", timeout_seconds=120,
                       give_up_after=BATCH_LIMIT)
        except ActivityError as err:
            await call("fail_assistant_job", "assistant", "POST", f"{base}/fail", {"reason": str(err.cause or err)})
            return "FAILED"
        return "SUCCEEDED"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        return await self.run_commit(lambda: call("create_assistant_job", "assistant", "POST", "/internal/assistant-jobs",
                                                  params["job"], retry=COMMIT_RETRY))

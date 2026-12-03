"""The AI assistant's activities (design v3.0): AssistantRankingWorkflow's steps, run HERE on assistant-tq;
the orchestrator's workflow calls them by name only.

    create_assistant_job   the commit: the job document (RUNNING), once
    rank_batch             score + meaning similarity for one batch of applications, saved
    finish_assistant_job   order them, plus a short model summary if the model is up
    fail_assistant_job     the workflow gave up: FAILED, with the reason

The steps have no user: they only read internal data about applications the recruiter was shown to own
when the job was created. Every write is idempotent (app/repositories/assistant_jobs.py)."""

from smarthire_common.activities import step

from app.services import assistant_jobs


class AssistantActivities:
    def __init__(self, state) -> None:
        self._state = state  # the app's state: settings, the model, the HTTP client and the peers' URLs

    @step("create_assistant_job")
    async def create_assistant_job(self, job: dict) -> dict:
        return await assistant_jobs.create(self._state, job)

    @step("rank_batch")
    async def rank_batch(self, job_id: str, batch: int) -> dict:
        return await assistant_jobs.rank_batch(self._state, job_id, batch)

    @step("finish_assistant_job")
    async def finish_assistant_job(self, job_id: str) -> dict:
        return await assistant_jobs.finish(self._state, job_id)

    @step("fail_assistant_job")
    async def fail_assistant_job(self, job_id: str, reason: str) -> dict:
        return await assistant_jobs.fail(job_id, reason)

    def all(self) -> list:
        return [self.create_assistant_job, self.rank_batch, self.finish_assistant_job, self.fail_assistant_job]

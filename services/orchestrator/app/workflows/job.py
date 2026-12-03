"""Job's workflows (design v3.0, flows W5, W6, W7). Started by Job by name; every step is a named activity
on the owning service's task queue.

JobPublishingWorkflow   id workflow_id("publish-job", job, version the client saw) (publish and READY edit)
    commit: request_publish (job-tq)  ->  sync_job_replica PROCESSING (application-tq)  ->
    build_structured_job (enrichment-tq)  ->  index_job_vector (semantic-tq)  ->  mark_ready (job-tq, writes
    JobReady: Notification emails the recruiter)  ->  replica READY
    on failure: delete_job_vector, delete_structured_job (compensations, reverse order)  ->  mark_failed
    (job-tq, writes JobPublishFailed with the reason)  ->  replica FAILED
JobClosingWorkflow      id workflow_id("close-job", job)   (CLOSED is final: a job closes once)
    commit: close_job (job-tq)  ->  close_job_applications (application-tq)  ->  signal each closed
    application  ->  close_job_vectors (semantic-tq)"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from app.workflows.application import application_workflow_id
from app.workflows.base import (
    APPLICATION,
    COMMIT_RETRY,
    ENRICHMENT,
    JOB,
    SEMANTIC,
    CommitFirst,
    business_error,
    step,
)

# A publishing step: up to 5 attempts (1, 2, 4, 8 s apart) and at most a minute in total, so a missing
# enrichment service fails the publish after a minute instead of waiting forever (as in Step 9.4)
STEP_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), backoff_coefficient=2.0,
                         maximum_interval=timedelta(seconds=10), maximum_attempts=5)
STEP_LIMIT = timedelta(seconds=60)
# Undoing must try harder: it is what keeps the data consistent
COMPENSATION_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=30))
STALE = "STALE_JOB_VERSION"


def _is_stale(err: BaseException) -> bool:
    cause = business_error(err)
    return cause is not None and cause.details and cause.details[0].get("code") == STALE


@workflow.defn
class JobPublishingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        job = self.committed  # the snapshot at the PROCESSING version, plus description and skills
        job_id, version = job["job_id"], job["version"]
        await step("sync_job_replica", APPLICATION, job)  # PROCESSING: nobody applies meanwhile

        stored = indexed = False
        current = "build_structured_job"
        try:
            await step("build_structured_job", ENRICHMENT, job_id, version, job["description"], job["required_skills"],
                       retry=STEP_RETRY, give_up_after=STEP_LIMIT)
            stored = True
            current = "index_job_vector"  # Phase 15: a job is READY only once it is searchable by meaning
            await step("index_job_vector", SEMANTIC, job_id, version,
                       {"recruiter_id": job["recruiter_id"], "title": job["title"], "description": job["description"],
                        "required_skills": job["required_skills"]}, retry=STEP_RETRY, give_up_after=STEP_LIMIT)
            indexed = True
            current = "mark_ready"
            ready = await step("mark_ready", JOB, job_id, version, retry=STEP_RETRY, give_up_after=STEP_LIMIT)
        except ActivityError as err:
            # Undo the completed steps, in reverse order
            if indexed:
                await step("delete_job_vector", SEMANTIC, job_id, version,
                           retry=COMPENSATION_RETRY, give_up_after=timedelta(minutes=10))
            if stored:
                await step("delete_structured_job", ENRICHMENT, job_id, version,
                           retry=COMPENSATION_RETRY, give_up_after=timedelta(minutes=10))
            if _is_stale(err):
                return "SUPERSEDED"  # edited or re-published since: a newer run owns the job
            reason = f"{current} failed: {err.cause}"[:500] if err.cause else f"{current} failed"
            workflow.logger.warning("publishing job %s v%s failed: %s", job_id, version, reason)
            try:
                failed = await step("mark_failed", JOB, job_id, version, reason, retry=STEP_RETRY)
            except ActivityError as mark_err:
                if _is_stale(mark_err):
                    return "SUPERSEDED"
                raise
            await step("sync_job_replica", APPLICATION, failed)
            return "FAILED"

        await step("sync_job_replica", APPLICATION, ready)  # READY: applications open
        return "READY"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        # The edit of a READY job brings content and stages: saved by the same step
        return await self.run_commit(lambda: step("request_publish", JOB, params["job_id"], params["expected_version"],
                                                  params.get("content"), params.get("stages"), retry=COMMIT_RETRY))


@workflow.defn
class JobClosingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        job = self.committed
        closed = await step("close_job_applications", APPLICATION, job["job_id"], job["version"])
        for application in closed["closed"]:
            try:  # stop scoring for an application that can't go on (best effort: it may have finished)
                await workflow.get_external_workflow_handle(
                    application_workflow_id(job["job_id"], application["candidate_id"])).signal("job_closed")
            except Exception:
                workflow.logger.info("no running workflow for application %s", application["application_id"])
        # Phase 15: closed jobs leave semantic retrieval (the vectors stay for history)
        await step("close_job_vectors", SEMANTIC, job["job_id"])
        return "DONE"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        return await self.run_commit(lambda: step("close_job", JOB, params["job_id"], params["expected_version"],
                                                  retry=COMMIT_RETRY))

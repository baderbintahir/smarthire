"""Application's workflows (design v3.0, flows W10-W13). Started by Application by name.

ApplicationWorkflow        id workflow_id("application", job, candidate)
    commit: submit (application-tq, writes ApplicationSubmitted)  ->  score_application (scoring-tq, writes
    CandidateScored), unless a withdraw / job_closed signal comes first  ->  record_score_and_advance
    (application-tq, writes ApplicationStageChanged, or SystemFailure if scoring gave up)
ApplicationActionWorkflow  ids workflow_id("stage", app, version), ("decision", app), ("withdraw", app)
    commit: change_stage / decide / withdraw (application-tq, each writes its event); withdraw then signals
    the ApplicationWorkflow
Notification sends the emails from those events (Kafka); the workflows only move the work along."""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from app.workflows.base import APPLICATION, COMMIT_RETRY, SCORING, CommitFirst, rejected, step

with workflow.unsafe.imports_passed_through():
    from smarthire_common.workflow_ids import workflow_id  # stdlib only: the same ids the services build

# Waiting for the resume to be parsed is normal: retry every few seconds, then up to a minute apart, for
# at most 10 minutes in total; past it the score is PENDING_MANUAL and the application still moves on
SCORING_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), backoff_coefficient=2.0,
                            maximum_interval=timedelta(minutes=1))
SCORING_LIMIT = timedelta(minutes=10)

def application_workflow_id(job_id: str, candidate_id: str) -> str:
    return workflow_id("application", job_id, candidate_id)  # what Application started it with


@workflow.defn
class ApplicationWorkflow(CommitFirst):
    def __init__(self) -> None:
        super().__init__()
        self.stop_reason: str | None = None

    @workflow.signal
    def withdraw(self) -> None:
        self.stop_reason = self.stop_reason or "WITHDRAWN"

    @workflow.signal
    def job_closed(self) -> None:
        self.stop_reason = self.stop_reason or "JOB_CLOSED"

    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        application, context = self.committed["application"], self.committed["context"]
        application_id, candidate_id, job_id = application["id"], application["candidate_id"], application["job_id"]

        scoring = workflow.start_activity(
            "score_application", {"application_id": application_id, "candidate_id": candidate_id, "job_id": job_id,
                                   "min_experience_years": context["min_experience_years"]},
            task_queue=SCORING, start_to_close_timeout=timedelta(seconds=30), schedule_to_close_timeout=SCORING_LIMIT,
            retry_policy=SCORING_RETRY, result_type=dict)
        stopped = asyncio.ensure_future(workflow.wait_condition(lambda: self.stop_reason is not None))
        # Whichever comes first: the score, or a stop signal (withdrawn, job closed)
        await workflow.wait([scoring, stopped], return_when=asyncio.FIRST_COMPLETED)
        if self.stop_reason is not None:
            scoring.cancel()
            return self.stop_reason
        stopped.cancel()

        try:
            result = scoring.result()
        except ActivityError as err:  # gave up (deadline) or impossible (422 CANNOT_SCORE): a human scores it
            workflow.logger.warning("application %s not scored: %s", application_id, err.cause)
            result = None
        # No score: PENDING_MANUAL, and the step reports a SystemFailure (operators see it in Analytics' failure
        # counts); the application still moves on
        await step("record_score_and_advance", APPLICATION, application_id, result["score"] if result else None)
        return "SCREENING" if result else "PENDING_MANUAL"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        result = await self.run_commit(lambda: step("submit", APPLICATION, params["application"], retry=COMMIT_RETRY))
        # The id is (job, candidate), so ANOTHER apply for the same job (another Idempotency-Key, so another
        # application id) can attach while this one runs: it is a duplicate, not a retry
        if result["application"]["id"] != params["application"]["id"]:
            raise rejected(409, "ALREADY_APPLIED", "You have already applied to this job")
        return result


@workflow.defn
class ApplicationActionWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        application = self.committed["application"]
        application_id, candidate_id = application["id"], application["candidate_id"]
        if "to_stage" not in params and "decision" not in params:  # withdrawn: stop scoring if it still runs
            try:
                await workflow.get_external_workflow_handle(
                    application_workflow_id(application["job_id"], candidate_id)).signal("withdraw")
            except Exception:
                workflow.logger.info("application %s: no running workflow to stop", application_id)
        return "DONE"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        application_id = params["application_id"]
        if "to_stage" in params:
            return await self.run_commit(lambda: step(
                "change_stage", APPLICATION, application_id, *[params[k] for k in ("to_stage", "version", "reason", "actor_id")],
                retry=COMMIT_RETRY))
        if "decision" in params:
            return await self.run_commit(lambda: step(
                "decide", APPLICATION, application_id, *[params[k] for k in ("decision", "version", "reason", "actor_id")],
                retry=COMMIT_RETRY))
        return await self.run_commit(lambda: step("withdraw", APPLICATION, application_id, retry=COMMIT_RETRY))

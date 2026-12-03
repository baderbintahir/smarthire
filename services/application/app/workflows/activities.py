"""Application's activities (design v3.0): the steps of the orchestrator's workflows on Application's data.
They run HERE, on application-tq; the workflows call them by name only.

    sync_job_replica           JobPublishingWorkflow: our copy of the job (PROCESSING, READY, FAILED)
    close_job_applications     JobClosingWorkflow: SUBMITTED applications of a closed job -> CLOSED
    submit                     ApplicationWorkflow's commit: quota lock + insert + ApplicationSubmitted
    record_score_and_advance   after scoring: the score, SUBMITTED -> SCREENING (+ event, or SystemFailure)
    change_stage / decide / withdraw   ApplicationActionWorkflow's commits

The rules and the transactions live in app/services/steps.py and replica.py; this file only adapts them to
Temporal's plain arguments. Every step is safe to run twice."""

import uuid

from smarthire_common.activities import step
from smarthire_common.db import session_scope

from app.services import replica, steps


class ApplicationActivities:
    def __init__(self, settings) -> None:
        self._settings = settings

    @step("sync_job_replica")
    async def sync_job_replica(self, snapshot: dict) -> dict:
        async with session_scope() as session:
            return {"updated": await replica.is_snapshot_applied(session, snapshot)}

    @step("close_job_applications")
    async def close_job_applications(self, job_id: str, version: int) -> dict:
        async with session_scope() as session:
            return {"closed": await replica.close_job(session, uuid.UUID(job_id), version)}

    @step("submit")
    async def submit(self, application: dict) -> dict:
        async with session_scope() as session:
            return await steps.submit(session, application, max_active=self._settings.max_active_applications)

    @step("record_score_and_advance")
    async def record_score_and_advance(self, application_id: str, score: float | None) -> dict:
        async with session_scope() as session:
            return await steps.record_score_and_advance(session, uuid.UUID(application_id), score)

    @step("change_stage")
    async def change_stage(self, application_id: str, to_stage: str, version: int, reason: str | None,
                           actor_id: str) -> dict:
        async with session_scope() as session:
            return await steps.change_stage(session, uuid.UUID(application_id), to_stage=to_stage, version=version,
                                            reason=reason, actor_id=uuid.UUID(actor_id))

    @step("decide")
    async def decide(self, application_id: str, decision: str, version: int, reason: str | None, actor_id: str) -> dict:
        async with session_scope() as session:
            return await steps.decide(session, uuid.UUID(application_id), decision=decision, version=version,
                                      reason=reason, actor_id=uuid.UUID(actor_id))

    @step("withdraw")
    async def withdraw(self, application_id: str) -> dict:
        async with session_scope() as session:
            return await steps.withdraw(session, uuid.UUID(application_id))

    def all(self) -> list:
        return [self.sync_job_replica, self.close_job_applications, self.submit, self.record_score_and_advance,
                self.change_stage, self.decide, self.withdraw]

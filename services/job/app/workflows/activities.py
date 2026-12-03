"""Job's activities (design v3.0): the steps of JobPublishingWorkflow and JobClosingWorkflow on Job's data.
They run HERE, on job-tq; the orchestrator's workflows call them by name only.

    request_publish   JobPublishingWorkflow's commit: DRAFT/FAILED (publish) or READY (edit) -> PROCESSING
    mark_ready        PROCESSING -> READY, + JobReady
    mark_failed       PROCESSING -> FAILED, + JobPublishFailed (with the reason)
    close_job         JobClosingWorkflow's commit: READY -> CLOSED

Every status change bumps the version, so a version tells exactly which change a step is about, and a
repeated step answers like the first time (app/services/publishing.py)."""

import uuid

from smarthire_common.activities import step
from smarthire_common.db import session_scope

from app.domain.job import JobStatus
from app.services import publishing


class JobActivities:
    @step("request_publish")
    async def request_publish(self, job_id: str, expected_version: int, content: dict | None, stages: list | None) -> dict:
        async with session_scope() as session:
            return await publishing.start_processing(session, uuid.UUID(job_id), expected_version, content=content,
                                                     stages=stages)

    @step("mark_ready")
    async def mark_ready(self, job_id: str, version: int) -> dict:
        async with session_scope() as session:
            return await publishing.finish_publishing(session, uuid.UUID(job_id), version, JobStatus.READY)

    @step("mark_failed")
    async def mark_failed(self, job_id: str, version: int, reason: str) -> dict:
        async with session_scope() as session:
            return await publishing.finish_publishing(session, uuid.UUID(job_id), version, JobStatus.FAILED,
                                                      reason=reason)

    @step("close_job")
    async def close_job(self, job_id: str, expected_version: int) -> dict:
        async with session_scope() as session:
            return await publishing.close(session, uuid.UUID(job_id), expected_version)

    def all(self) -> list:
        return [self.request_publish, self.mark_ready, self.mark_failed, self.close_job]

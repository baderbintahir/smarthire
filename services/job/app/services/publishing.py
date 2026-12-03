"""Job's workflow steps (design v3.0): our activities (app/workflows/activities.py) for the orchestrator's
JobPublishingWorkflow and JobClosingWorkflow. Each is one transaction and safe to run twice (Temporal
repeats a step after a timeout): "already done" answers like the first time and writes no second event.

Every status change bumps the version, so a version tells exactly which change a step is about:
    start_processing(v)   DRAFT/FAILED (publish) or READY (edit) at v  ->  PROCESSING at v+1
    finish_publishing(v, READY|FAILED)  PROCESSING at v  ->  READY / FAILED at v+1
    close(v)              READY at v  ->  CLOSED at v+1"""

import uuid
from datetime import datetime

from smarthire_common.events import new_event
from smarthire_common.outbox import add_outbox_event
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain import job as rules
from app.domain.errors import JobNotFoundError, JobTransitionError, JobVersionConflictError, StaleJobVersionError
from app.domain.job import JobStatus
from app.models import Job
from app.repositories import jobs as jobs_repo
from app.services.jobs import snapshot


async def _get_job_or_raise(session: AsyncSession, job_id: uuid.UUID) -> Job:
    job = await jobs_repo.get(session, job_id)
    if job is None:
        raise JobNotFoundError()
    return job


async def workflow_view(session: AsyncSession, job: Job) -> dict:
    """The snapshot other services need (Application's replica), plus what enrichment needs."""
    stages = (await jobs_repo.stages_for(session, [job.id]))[job.id]
    return {**snapshot(job, stages), "description": job.description, "required_skills": job.required_skills}


async def start_processing(session: AsyncSession, job_id: uuid.UUID, expected_version: int, *,
                           content: dict | None = None, stages: list[str] | None = None) -> dict:
    """The commit step of JobPublishingWorkflow. content=None: publish a DRAFT/FAILED job; content given:
    the edit of a READY job (saved here, in the same transaction as PROCESSING)."""
    job = await _get_job_or_raise(session, job_id)
    if job.status == JobStatus.PROCESSING and job.version == expected_version + 1:
        return await workflow_view(session, job)  # a retried step: already done
    if job.version != expected_version:
        raise JobVersionConflictError()
    if content is not None:
        if rules.status_after_edit(job.status) != JobStatus.PROCESSING:
            raise JobTransitionError(job.status, JobStatus.PROCESSING)  # only READY edits are workflow steps
        values = {**content, "deadline": datetime.fromisoformat(content["deadline"]) if content["deadline"] else None}
        changed = await jobs_repo.is_job_updated_at_version(session, job_id, expected_version, status=JobStatus.PROCESSING,
                                                    **values)
        if changed:
            await jobs_repo.replace_stages(session, job_id, stages)
    else:
        rules.publish(job.status)  # DRAFT or FAILED only (409 otherwise)
        changed = await jobs_repo.is_job_updated_at_version(session, job_id, expected_version, status=JobStatus.PROCESSING)
    if not changed:
        raise JobVersionConflictError()  # someone saved between our read and the update
    await session.commit()
    await session.refresh(job)
    return await workflow_view(session, job)


async def finish_publishing(session: AsyncSession, job_id: uuid.UUID, version: int, status: str, *,
                            reason: str | None = None) -> dict:
    """mark_ready / mark_failed: PROCESSING -> READY or FAILED, only for the version this workflow made.
    The change and its event (JobReady: the full snapshot; JobPublishFailed: with the reason) commit together;
    Notification emails the recruiter from the event, Analytics counts it."""
    if await jobs_repo.is_publishing_finished(session, job_id, version, status):
        job = await _get_job_or_raise(session, job_id)
        await session.refresh(job)
        if status == JobStatus.READY:
            stages = (await jobs_repo.stages_for(session, [job.id]))[job.id]
            event = new_event("JobReady", producer="job", payload=snapshot(job, stages))
        else:
            event = new_event("JobPublishFailed", producer="job", payload={
                "job_id": str(job.id), "recruiter_id": str(job.recruiter_id), "version": job.version,
                "reason": reason or "publishing failed"})
        await add_outbox_event(session, event, key=str(job_id))  # key = job: one job's events stay in order
        await session.commit()
    job = await _get_job_or_raise(session, job_id)
    await session.refresh(job)
    if job.status != status or job.version != version + 1:
        raise StaleJobVersionError(job_id, version)  # edited or re-published since: a newer run owns it
    return await workflow_view(session, job)


async def close(session: AsyncSession, job_id: uuid.UUID, expected_version: int) -> dict:
    """The commit step of JobClosingWorkflow: READY -> CLOSED (final)."""
    job = await _get_job_or_raise(session, job_id)
    if job.status == JobStatus.CLOSED and job.version == expected_version + 1:
        return await workflow_view(session, job)  # a retried step
    if job.version != expected_version:
        raise JobVersionConflictError()
    rules.close(job.status)
    if not await jobs_repo.is_job_updated_at_version(session, job_id, expected_version, status=JobStatus.CLOSED):
        raise JobVersionConflictError()
    await session.commit()
    await session.refresh(job)
    return await workflow_view(session, job)

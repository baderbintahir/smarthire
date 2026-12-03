"""Candidate's activities (design v3.0): the steps of the orchestrator's workflows that touch Candidate's data.
They run HERE; the workflows call them by name only.

    candidate-tq (the candidate container)
        create_candidate_profile   RegistrationWorkflow / RoleChangeWorkflow: an empty profile, once
        register_resume            ResumeProcessingWorkflow's commit: the old resume inactive, this one UPLOADED
        record_resume_failure      the parser or the semantic index gave up: a SystemFailure event for Analytics
    resume-tq (the candidate-parser container: same image, ACTIVITY_TASK_QUEUE=resume-tq)
        parse_resume               CPU-heavy text extraction, kept away from the public API

Every step is safe to run twice (Temporal may repeat it)."""

import uuid

from smarthire_common.activities import step
from smarthire_common.db import session_scope
from smarthire_common.errors import AppError, NotFoundError
from smarthire_common.events import new_event
from smarthire_common.outbox import add_outbox_event_once
from smarthire_common.workflow_ids import NAMESPACE

from app.models import ResumeStatus
from app.repositories import candidates as repo
from app.schemas.candidate import ResumeOut
from app.services import candidates as service
from app.services import parsing

RESUME_PARSER_QUEUE = "resume-tq"


class CandidateActivities:
    def __init__(self, settings) -> None:
        self._settings = settings

    @step("create_candidate_profile")
    async def create_candidate_profile(self, candidate_id: str) -> dict:
        """An empty profile with the user's id, unless one exists (a retried step, or a granted-revoked-
        granted user keeps their old one)."""
        async with session_scope() as session:
            await repo.create_empty(session, uuid.UUID(candidate_id))
        return {"candidate_id": candidate_id}

    @step("register_resume")
    async def register_resume(self, resume: dict) -> dict:
        async with session_scope() as session:
            return ResumeOut.model_validate(await service.register_resume(session, resume)).model_dump(mode="json")

    @step("record_resume_failure")
    async def record_resume_failure(self, resume_id: str, source: str) -> dict:
        """One SystemFailure per resume and source: the event id is made from both, so a repeated step adds
        nothing (Analytics counts failures across scoring, notifications and indexing)."""
        event = new_event("SystemFailure", producer="candidate", event_id=uuid.uuid5(NAMESPACE, f"resume-failure:{resume_id}:{source}"),
                          payload={"source": source, "kind": "WORKFLOW_FAILED", "detail": f"resume {resume_id}"})
        async with session_scope() as session:
            await add_outbox_event_once(session, event, key=resume_id)
        return {}

    @step("parse_resume")
    async def parse_resume(self, resume_id: str) -> dict:
        """An unreadable file is a 422: retrying can't fix it (the resume is FAILED with its parse_error)."""
        outcome = await parsing.parse_resume(uuid.UUID(resume_id))
        if outcome == "missing":
            raise NotFoundError("Resume not found", code="RESUME_NOT_FOUND")
        if outcome == "skipped":  # a repeated step: answer what the first run decided
            async with session_scope() as session:
                resume = await repo.get_resume(session, uuid.UUID(resume_id))
                outcome = "parsed" if resume.status == ResumeStatus.PARSED else "failed"
        if outcome == "failed":
            raise AppError("The resume could not be read", code="RESUME_UNREADABLE", http_status=422)
        return {"status": "PARSED"}

    def all(self) -> list:
        """The activities for this container's queue: the parser container runs only parse_resume."""
        if self._settings.activity_task_queue == RESUME_PARSER_QUEUE:
            return [self.parse_resume]
        return [self.create_candidate_profile, self.register_resume, self.record_resume_failure]

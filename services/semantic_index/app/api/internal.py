"""Internal API (design v2.1). Steps that CHANGE vectors are called by the orchestrator only: its token and an
Idempotency-Key are required. The similarity read is for Scoring, protected by the network like the
other services' internal reads.

    PUT    /internal/job-vectors/{job_id}/{version}    index_job_vector   (JobPublishingWorkflow)
    DELETE /internal/job-vectors/{job_id}/{version}    delete_job_vector  (its compensation)
    POST   /internal/job-vectors/{job_id}/close        close_job_vectors  (JobClosingWorkflow)
    PUT    /internal/resume-vectors/{resume_id}        index_resume       (ResumeProcessingWorkflow)
    GET    /internal/similarity?job_id=&candidate_id=  Scoring's semantic component"""

import uuid

from fastapi import APIRouter, Depends, status
from pydantic import BaseModel
from smarthire_common.internal import idempotency_key
from smarthire_common.service_auth import require_orchestrator

from app.repositories import vectors
from app.services import indexing, search

router = APIRouter(prefix="/internal", tags=["internal"])
STEP = [Depends(require_orchestrator), Depends(idempotency_key)]


class JobContent(BaseModel):
    recruiter_id: uuid.UUID
    title: str
    description: str
    required_skills: list[str]


@router.put("/job-vectors/{job_id}/{version}", dependencies=STEP)
async def index_job_vector(job_id: uuid.UUID, version: int, body: JobContent) -> dict:
    return await indexing.index_job(str(job_id), version, recruiter_id=str(body.recruiter_id), title=body.title,
                                    description=body.description, required_skills=body.required_skills)


@router.delete("/job-vectors/{job_id}/{version}", status_code=status.HTTP_204_NO_CONTENT, dependencies=STEP)
async def delete_job_vector(job_id: uuid.UUID, version: int):
    await vectors.delete_job_version(str(job_id), version)  # deleting what isn't there is fine (a repeated step)


@router.post("/job-vectors/{job_id}/close", dependencies=STEP)
async def close_job_vectors(job_id: uuid.UUID) -> dict:
    await vectors.set_job_status(str(job_id), "CLOSED")  # retrieval shows READY jobs only
    return {"job_id": str(job_id), "status": "CLOSED"}


@router.put("/resume-vectors/{resume_id}", dependencies=STEP)
async def index_resume(resume_id: uuid.UUID) -> dict:
    return await indexing.index_resume(str(resume_id))


@router.get("/similarity")
async def similarity(job_id: uuid.UUID, candidate_id: uuid.UUID) -> dict:
    return {"job_id": str(job_id), "candidate_id": str(candidate_id),
            "similarity": await search.similarity(str(job_id), str(candidate_id))}

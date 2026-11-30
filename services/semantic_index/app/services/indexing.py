"""Workflow steps (design v2.1): the orchestrator calls these through /internal/*. Each is safe to run
twice: point ids are derived from the data (vectors.point_id), so a repeated step overwrites, never adds.

    index_job_vector     JobPublishingWorkflow, before mark_ready (a job is READY only once it is searchable)
    delete_job_vector    its compensation
    close_job_vectors    JobClosingWorkflow
    index_resume         ResumeProcessingWorkflow, after parse_resume"""

import uuid

from app.domain.text import chunks, job_text
from app.repositories import peers, vectors
from app.services.embedding import get_embedder


async def index_job(job_id: str, version: int, *, recruiter_id: str, title: str, description: str,
                    required_skills: list[str]) -> dict:
    text = job_text(title, description, required_skills)
    (vector,) = await get_embedder().embed([text])
    # status READY: written just before mark_ready; if mark_ready fails, the compensation deletes the vector
    await vectors.upsert_job(job_id, version, vector, {"recruiter_id": recruiter_id, "status": "READY",
                                                        "title": title, "skills": required_skills, "text": text})
    await vectors.delete_job_versions_before(job_id, version)
    return {"job_id": job_id, "version": version}


async def index_resume(resume_id: str) -> dict:
    found = await peers.resume_text(resume_id)
    candidate_id = found["candidate_id"]
    # UUIDv7 starts with its creation time in milliseconds: it orders a candidate's resumes
    uploaded_ms = uuid.UUID(resume_id).int >> 80
    if await vectors.has_newer_resume(candidate_id, uploaded_ms):
        return {"resume_id": resume_id, "chunks": 0, "superseded": True}  # a newer upload is already indexed
    pieces = chunks(found["text"])
    vectors_ = await get_embedder().embed(pieces) if pieces else []
    await vectors.replace_resume(candidate_id, resume_id, uploaded_ms, list(zip(pieces, vectors_)))
    return {"resume_id": resume_id, "chunks": len(pieces), "superseded": False}


async def delete_job_version(job_id: str, version: int) -> None:
    await vectors.delete_job_version(job_id, version)  # deleting what isn't there is fine (a repeated step)


async def close_job(job_id: str) -> dict:
    await vectors.set_job_status(job_id, "CLOSED")  # retrieval shows READY jobs only
    return {"job_id": job_id, "status": "CLOSED"}

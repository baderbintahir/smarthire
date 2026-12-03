"""Internal API: reads for other services, protected by the network like every service's internal reads.

    GET /internal/similarity?job_id=&candidate_id=  Scoring's semantic component

Design v3.0: the steps that CHANGE vectors are activities (app/workflows/activities.py), not endpoints."""

import uuid

from fastapi import APIRouter

from app.services import search


router = APIRouter(prefix="/internal", tags=["internal"])


@router.get("/similarity")
async def similarity(job_id: uuid.UUID, candidate_id: uuid.UUID) -> dict:
    return {"job_id": str(job_id), "candidate_id": str(candidate_id),
            "similarity": await search.similarity(str(job_id), str(candidate_id))}

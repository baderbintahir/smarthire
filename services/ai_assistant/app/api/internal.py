"""Workflow steps of AssistantRankingWorkflow (design v2.1): the orchestrator's token + Idempotency-Key.

    POST /internal/assistant-jobs                   commit: create the job document
    POST /internal/assistant-jobs/{id}/batches/{n}  rank_batch
    POST /internal/assistant-jobs/{id}/finish       finish (order + optional model summary)
    POST /internal/assistant-jobs/{id}/fail         the workflow gave up"""

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel
from smarthire_common.internal import idempotency_key
from smarthire_common.service_auth import require_orchestrator

from app.services import assistant_jobs

router = APIRouter(prefix="/internal/assistant-jobs", tags=["internal"],
                   dependencies=[Depends(require_orchestrator), Depends(idempotency_key)])


class Failure(BaseModel):
    reason: str


@router.post("")
async def create(job: dict, request: Request) -> dict:
    return await assistant_jobs.create(request.app.state, job)


@router.post("/{job_id}/batches/{batch}")
async def rank_batch(job_id: str, batch: int, request: Request) -> dict:
    return await assistant_jobs.rank_batch(request.app.state, job_id, batch)


@router.post("/{job_id}/finish")
async def finish(job_id: str, request: Request) -> dict:
    return await assistant_jobs.finish(request.app.state, job_id)


@router.post("/{job_id}/fail")
async def fail(job_id: str, body: Failure) -> dict:
    return await assistant_jobs.fail(job_id, body.reason)

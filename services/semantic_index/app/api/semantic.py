"""Public API through the gateway (/api/semantic/* -> /semantic/*). The token is verified here too (rule 7)."""

import uuid
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field, StringConstraints
from smarthire_common.auth import CurrentUser, get_current_user, require_role

from app.services import search

router = APIRouter(prefix="/semantic", tags=["semantic"])
Query = Annotated[str, StringConstraints(strip_whitespace=True, min_length=2, max_length=1000)]


class ApplicantSearch(BaseModel):
    job_id: uuid.UUID
    query: Query | None = None  # none: rank by the job itself
    limit: int = Field(10, ge=1, le=50)


class Retrieve(BaseModel):
    collection: Literal["jobs", "resumes"]
    query: Query
    limit: int = Field(5, ge=1, le=20)


@router.post("/search")
async def search_applicants(body: ApplicantSearch, request: Request,
                            user: CurrentUser = Depends(require_role("RECRUITER"))) -> dict:
    """A recruiter ranks the applicants of THEIR job by meaning (Application refuses anyone else)."""
    items = await search.search_applicants(str(body.job_id), body.query, body.limit,
                                           request.headers["Authorization"])
    return {"items": items}


@router.post("/retrieve")
async def retrieve(body: Retrieve, user: CurrentUser = Depends(get_current_user)) -> dict:
    """Context for the AI assistant: published jobs for anyone, resume text only for its own candidate."""
    return {"items": await search.retrieve(user, body.collection, body.query, body.limit)}

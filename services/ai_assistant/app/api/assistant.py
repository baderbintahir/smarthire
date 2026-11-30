"""Public API through the gateway (/api/assistant/* -> /assistant/*). The gateway's assistant upstream allows
300 s reads and streams SSE unbuffered (Step 4.5)."""

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, StringConstraints
from smarthire_common.auth import CurrentUser, get_current_user, require_role

from app.services import assistant_jobs, chat
from app.services.tools import Tools

router = APIRouter(prefix="/assistant", tags=["assistant"])
Message = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=4000)]


class Question(BaseModel):
    message: Message
    conversation_id: str | None = None
    job_id: str | None = None  # what the question is about, if anything
    application_id: str | None = None


class NewJob(BaseModel):
    kind: Literal["rank_applicants"]
    job_id: str


def _tools(request: Request) -> Tools:
    state = request.app.state
    return Tools(state.urls, state.http, request.headers["Authorization"])


async def _ask(agent: str, body: Question, request: Request, user: CurrentUser) -> StreamingResponse:
    state = request.app.state
    conversation_id, history, intent = await chat.prepare(state, user, agent, body)  # JSON errors happen here
    return StreamingResponse(
        chat.stream_answer(state, user, agent, body, _tools(request), conversation_id, history, intent),
        media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.post("/recruiter")
async def ask_recruiter(body: Question, request: Request, user: CurrentUser = Depends(require_role("RECRUITER"))):
    return await _ask("recruiter", body, request, user)


@router.post("/candidate")
async def ask_candidate(body: Question, request: Request, user: CurrentUser = Depends(require_role("CANDIDATE"))):
    return await _ask("candidate", body, request, user)


@router.get("/conversations")
async def my_conversations(user: CurrentUser = Depends(get_current_user)) -> dict:
    return {"items": await chat.my_conversations(user)}


@router.get("/conversations/{conversation_id}")
async def conversation(conversation_id: str, user: CurrentUser = Depends(get_current_user)) -> dict:
    return await chat.my_conversation(user, conversation_id)


@router.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
async def start_job(body: NewJob, request: Request, user: CurrentUser = Depends(require_role("RECRUITER"))) -> dict:
    """Long work in the background (Step 16.6): 202 + the job id; poll GET /assistant/jobs/{id}."""
    result = await assistant_jobs.start(request.app.state, user, _tools(request), body.job_id)
    return {"id": result["id"], "status": "RUNNING"}


@router.get("/jobs/{job_id}")
async def get_job(job_id: str, user: CurrentUser = Depends(get_current_user)) -> dict:
    return await assistant_jobs.get_own(user, job_id)

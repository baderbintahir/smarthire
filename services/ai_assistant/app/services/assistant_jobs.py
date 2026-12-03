"""Long-running assistant jobs (Step 16.6): "rank all 400 applicants for job X" is too big for one request.

    POST /assistant/jobs         the recruiter's request: the applicant list is read NOW, with their token
                                 (Application's owner check), then the orchestrator's AssistantRankingWorkflow
                                 (started by name) runs it: 202 + the job id right away
    commit step                  create the job document (RUNNING)
    rank_batch steps (one each)  score + meaning similarity for 25 applications, saved
    finish step                  order them, and a short model summary of the top ones if the model is up
    GET /assistant/jobs/{id}     progress and result, owner only

The workflow steps have no user, so they only read internal data about applications the recruiter was
shown to own when the job was created."""

import math

import httpx
from smarthire_common.auth import CurrentUser
from smarthire_common.errors import NotFoundError
from smarthire_common.models import new_id
from smarthire_common.workflow_ids import workflow_id

from app.domain.prompts import system_prompt
from app.domain.ranking import rank
from app.repositories import assistant_jobs
from app.services.llm import LLMUnavailable, Usage


async def start(state, user: CurrentUser, tools, job_id: str) -> dict:
    applicants = await tools.get_applicants(job_id)
    if applicants is None:
        raise NotFoundError("Job not found", code="JOB_NOT_FOUND")
    job = {"_id": str(new_id()), "user_id": str(user.user_id), "kind": "rank_applicants",
           "params": {"job_id": job_id, "applications": [
               {"application_id": str(a["id"]), "candidate_id": str(a["candidate_id"]),
                "candidate_name": a["candidate_name"]} for a in applicants]}}
    return await state.workflows.run("AssistantRankingWorkflow", id=workflow_id("assistant-job", job["_id"]),
                                     input={"job": job})


def view(doc: dict) -> dict:
    return {"id": doc["_id"], "kind": doc["kind"], "status": doc["status"], "progress": doc["progress"],
            "result": doc["result"], "created_at": doc["created_at"], "finished_at": doc["finished_at"]}


async def get_own(user: CurrentUser, job_id: str) -> dict:
    doc = await assistant_jobs.get(job_id)
    if doc is None or doc["user_id"] != str(user.user_id):
        raise NotFoundError("Assistant job not found", code="ASSISTANT_JOB_NOT_FOUND")
    return view(doc)


# ---------------------------------------------------------------- workflow steps


async def create(state, job: dict) -> dict:
    doc = await assistant_jobs.create(job)
    total = len(doc["params"]["applications"])
    return {"id": doc["_id"], "batches": math.ceil(total / state.settings.ranking_batch_size)}


async def _internal(http: httpx.AsyncClient, url: str, **params) -> dict | None:
    response = await http.get(url, params=params)
    if response.status_code == 404:
        return None
    response.raise_for_status()  # anything else: the step fails and Temporal retries it
    return response.json()


async def rank_batch(state, job_id: str, batch: int) -> dict:
    doc = await assistant_jobs.get(job_id)
    if doc is None:
        raise NotFoundError("Assistant job not found", code="ASSISTANT_JOB_NOT_FOUND")
    size = state.settings.ranking_batch_size
    urls, entries = state.urls, []
    for a in doc["params"]["applications"][batch * size:(batch + 1) * size]:
        score = await _internal(state.http, f"{urls['scoring']}/scores/{a['application_id']}")
        similar = await _internal(state.http, f"{urls['semantic']}/internal/similarity",
                                  job_id=doc["params"]["job_id"], candidate_id=a["candidate_id"])
        entries.append({**a, "score": score["score"] if score else None,
                        "missing_skills": (score or {}).get("breakdown", {}).get("missing_skills"),
                        "similarity": similar["similarity"] if similar else None})
    await assistant_jobs.save_entries(job_id, entries)
    return {"id": job_id, "batch": batch, "ranked": len(entries)}


async def finish(state, job_id: str) -> dict:
    doc = await assistant_jobs.get(job_id)
    if doc is None:
        raise NotFoundError("Assistant job not found", code="ASSISTANT_JOB_NOT_FOUND")
    if doc["status"] != "RUNNING":
        return view(doc)  # a repeated step
    ranking = rank(list(doc["entries"].values()))
    summary = None
    if state.llm.available and ranking:
        usage, parts = Usage(), []
        try:  # a short summary of the top ten; without the model the ranking alone is still the result
            async for text in state.llm.stream(system_prompt("recruiter", "shortlist", {"ranked_applicants": ranking[:10]}),
                                               [{"role": "user", "content": "Summarize the top applicants."}], usage):
                parts.append(text)
            summary = "".join(parts)
        except LLMUnavailable:
            pass
    await assistant_jobs.finish(job_id, "SUCCEEDED", {"ranking": ranking, "summary": summary})
    return view(await assistant_jobs.get(job_id))


async def fail(job_id: str, reason: str) -> dict:
    await assistant_jobs.finish(job_id, "FAILED", {"error": reason[:500]})
    return {"id": job_id, "status": "FAILED"}

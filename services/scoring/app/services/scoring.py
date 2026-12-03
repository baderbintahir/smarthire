"""Use case: score one application (Step 10.3; design v3.0: the score_application step of the
orchestrator's ApplicationWorkflow, our activity on scoring-tq).

Errors are split in two, because the orchestrator treats them differently:
- RETRYABLE (503): the resume isn't parsed YET, Candidate/Enrichment is down. The step runs again later.
- BUSINESS (422 CANNOT_SCORE): no resume, unreadable resume, unknown job. Waiting won't change it; the
  workflow marks the score PENDING_MANUAL (a human looks at it).
Idempotent: the score is upserted by application id, so a repeated step keeps one score, and CandidateScored
is written (with the score, in ONE Mongo transaction) only the first time."""

import httpx
from smarthire_common.errors import AppError, ServiceUnavailableError
from smarthire_common.events import new_event
from smarthire_common.mongo import get_client
from smarthire_common.mongo_outbox import add_outbox_event

from app.domain.scoring import combine, score
from app.repositories import peers, scores


def _cannot(reason: str) -> AppError:
    return AppError(reason, code="CANNOT_SCORE", http_status=422)


async def score_application(application_id: str, candidate_id: str, job_id: str,
                            min_experience_years: float | None = None, *, semantic_weight: float = 0.2) -> dict:
    try:
        facts = await peers.candidate_facts(candidate_id)
        resume = (facts or {}).get("resume")
        if resume is None:
            raise _cannot("the candidate has no resume")
        if resume["status"] == "UPLOADED":
            raise ServiceUnavailableError("resume not parsed yet", code="RESUME_NOT_PARSED")  # it will be soon
        if resume["status"] != "PARSED":
            raise _cannot(f"resume could not be parsed: {resume.get('parse_error')}")
        job = await peers.structured_job(job_id)
    except httpx.HTTPError as exc:
        raise ServiceUnavailableError(f"a peer service is unavailable: {exc}", code="PEER_UNAVAILABLE") from None
    if job is None:
        raise _cannot("no structured data for this job")

    parsed = resume["parsed_data"]
    years = [y for y in (parsed.get("experience_years"), facts.get("experience_years")) if y is not None]
    result = score(job_skills=job["skills"], required_skills=job.get("required_skills", []),
                   candidate_skills=parsed["skills"], min_experience_years=min_experience_years,
                   candidate_years=max(years) if years else None)
    rule_score = result["score"]
    final, semantic = combine(rule_score, await peers.similarity(job_id, candidate_id), semantic_weight)
    result = {"score": final, "breakdown": {**result["breakdown"], "rule_score": rule_score, "semantic_score": semantic,
                                            "semantic_weight": semantic_weight if semantic is not None else 0.0}}
    doc = {"job_id": job_id, "candidate_id": candidate_id, "score": final, "rule_score": rule_score,
           "semantic_score": semantic, "breakdown": result["breakdown"]}
    # ONE Mongo transaction: the score and its CandidateScored event are saved together or not at all
    async with get_client().start_session() as session:
        async with await session.start_transaction():
            if await scores.is_first_score_saved(application_id, doc, session=session):  # first time: tell others
                event = new_event("CandidateScored", producer="scoring", payload={
                    "application_id": application_id, "job_id": job_id, "candidate_id": candidate_id,
                    "score": final, "breakdown": result["breakdown"]})
                await add_outbox_event(event, key=application_id, session=session)
    return result

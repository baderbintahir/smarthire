"""Reading by meaning (Step 15.5). Every search carries a filter chosen HERE, from the verified token or from
the job's owner check in Application, never from what the caller asks for (E.12: data isolation).

    similarity           Scoring: how close a candidate's resume is to a job (0..1)
    search_applicants    recruiter: rank a job's applicants by meaning
    retrieve             any signed-in user: context for the AI assistant (Phase 16)"""

from smarthire_common.auth import CurrentUser
from smarthire_common.errors import AppError, ForbiddenError, NotFoundError

from app.repositories import peers, vectors
from app.services.embedding import embed_one


async def similarity(job_id: str, candidate_id: str) -> float:
    job = await vectors.latest_job(job_id)
    if job is None:
        raise NotFoundError("This job has no vector", code="JOB_NOT_INDEXED")
    score = await vectors.best_chunk_score(job.vector, candidate_id)
    if score is None:
        raise NotFoundError("This candidate has no indexed resume", code="RESUME_NOT_INDEXED")
    return max(0.0, score)  # cosine can be slightly negative for unrelated texts


async def search_applicants(job_id: str, query: str | None, limit: int, authorization: str) -> list[dict]:
    # Application answers only to the job's owner (404 for anyone else): that IS the permission check
    applications = {a["candidate_id"]: a for a in await peers.applicants(job_id, authorization)}
    if not applications:
        return []
    if query:
        vector = await embed_one(query)
    else:
        job = await vectors.latest_job(job_id)
        if job is None:
            raise AppError("This job is not indexed yet", code="JOB_NOT_INDEXED", http_status=409)
        vector = job.vector
    hits = await vectors.best_chunk_per_candidate(vector, list(applications), limit)
    return [{"candidate_id": hit.payload["candidate_id"],
             "application_id": applications[hit.payload["candidate_id"]]["id"],
             "candidate_name": applications[hit.payload["candidate_id"]]["candidate_name"],
             "similarity": round(max(0.0, hit.score), 4),
             "matching_text": hit.payload["text"]} for hit in hits]


async def retrieve(user: CurrentUser, collection: str, query: str, limit: int) -> list[dict]:
    vector = await embed_one(query)
    if collection == vectors.JOBS:
        hits = await vectors.search(vectors.JOBS, vector, limit, status="READY")  # published jobs are public
        return [{"job_id": h.payload["job_id"], "title": h.payload["title"], "score": round(h.score, 4),
                 "text": h.payload["text"]} for h in hits]
    # Resumes: a candidate reads their OWN resume only. Recruiters rank applicants with search_applicants
    if not user.has_role("CANDIDATE"):
        raise ForbiddenError("Only candidates can retrieve resume text (their own)")
    hits = await vectors.search(vectors.RESUMES, vector, limit, candidate_id=str(user.user_id))
    return [{"resume_id": h.payload["resume_id"], "chunk_no": h.payload["chunk_no"], "score": round(h.score, 4),
             "text": h.payload["text"]} for h in hits]

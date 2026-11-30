"""Tools (Step 16.2): plain async functions that ask the owning services. The rule that keeps data safe:

    PUBLIC endpoints get the USER's token, so each service's own permission checks decide what the user may
    see (Application answers 404 to a recruiter who doesn't own the job, Candidate 403 to a stranger, ...).
    INTERNAL reads (structured job, score, similarity) carry no user, so a tool only calls one AFTER a public
    call with the user's token proved access to the same job or application.

Every filter comes from the token or from those checks, never from the user's message."""

import httpx
from smarthire_common.errors import AppError, ServiceUnavailableError


class Tools:
    def __init__(self, urls: dict[str, str], http: httpx.AsyncClient, authorization: str) -> None:
        self._urls, self._http, self._auth = urls, http, authorization

    async def _call(self, method: str, service: str, path: str, *, user: bool = True, **kwargs) -> dict | None:
        """JSON on success, None for 404 (not found OR not yours: services don't tell them apart)."""
        headers = {"Authorization": self._auth} if user else {}
        try:
            response = await self._http.request(method, self._urls[service] + path, headers=headers, **kwargs)
        except httpx.HTTPError as exc:
            raise ServiceUnavailableError(f"{service} is unavailable ({type(exc).__name__})") from None
        if response.status_code == 404:
            return None
        if response.status_code == 403:
            raise AppError("You don't have access to that", code="FORBIDDEN", http_status=403)
        if response.is_error:
            raise ServiceUnavailableError(f"{service} answered {response.status_code}")
        return response.json()

    # ---- jobs (public data once READY; drafts only for their owner: Job decides)
    async def get_job(self, job_id: str) -> dict | None:
        return await self._call("GET", "job", f"/jobs/{job_id}")

    async def get_structured_job(self, job_id: str) -> dict | None:
        if await self.get_job(job_id) is None:  # the user's own check first
            return None
        return await self._call("GET", "enrichment", f"/jobs/{job_id}/structured", user=False)

    # ---- recruiter's applicants (Application: job owner only)
    async def get_applicants(self, job_id: str) -> list[dict] | None:
        board = await self._call("GET", "application", f"/jobs/{job_id}/applications", params={"limit": 200})
        return None if board is None else board["items"]

    async def get_application(self, application_id: str) -> dict | None:
        return await self._call("GET", "application", f"/applications/{application_id}")

    async def get_score(self, application_id: str) -> dict | None:
        if await self.get_application(application_id) is None:  # the applicant or the job owner only
            return None
        return await self._call("GET", "scoring", f"/scores/{application_id}", user=False)

    async def get_candidate_profile(self, candidate_id: str) -> dict | None:
        return await self._call("GET", "candidate", f"/candidates/{candidate_id}")

    async def search_applicants(self, job_id: str, query: str | None = None, limit: int = 10) -> list[dict] | None:
        found = await self._call("POST", "semantic", "/semantic/search",
                                 json={"job_id": job_id, "query": query, "limit": limit})
        return None if found is None else found["items"]

    # ---- the candidate's own data
    async def my_profile(self) -> dict | None:
        return await self._call("GET", "candidate", "/candidates/me")

    async def semantic_retrieve(self, collection: str, query: str, limit: int = 5) -> list[dict]:
        """jobs: published jobs; resumes: the caller's OWN resume only (the semantic index enforces it)."""
        found = await self._call("POST", "semantic", "/semantic/retrieve",
                                 json={"collection": collection, "query": query[:1000], "limit": limit})
        return [] if found is None else found["items"]

    async def similarity(self, job_id: str, candidate_id: str) -> float | None:
        """Only for the caller's own candidate id (the agents pass the token's user id)."""
        found = await self._call("GET", "semantic", "/internal/similarity", user=False,
                                 params={"job_id": job_id, "candidate_id": candidate_id})
        return None if found is None else found["similarity"]

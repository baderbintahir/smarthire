"""Reading other services' INTERNAL APIs (Candidate, Job Enrichment, Semantic index). Scoring owns no copy of resumes
or jobs: it asks the owners at scoring time (the orchestrator retries the step if one of them is down).

TODO(Phase 14): service-to-service authentication; today these calls rely on the internal network."""

import logging

import httpx

log = logging.getLogger(__name__)

_http: httpx.AsyncClient | None = None
_urls: dict[str, str] = {}


def init_peers(candidate_url: str, enrichment_url: str, semantic_url: str = "http://semantic", *,
               transport: httpx.AsyncBaseTransport | None = None) -> None:
    """transport: tests pass a fake (httpx.MockTransport) instead of the network."""
    global _http
    _http = httpx.AsyncClient(timeout=5.0, transport=transport)
    _urls.update(candidate=candidate_url.rstrip("/"), enrichment=enrichment_url.rstrip("/"),
                 semantic=semantic_url.rstrip("/"))


async def close_peers() -> None:
    global _http
    if _http is not None:
        await _http.aclose()
    _http = None


async def _get(url: str) -> dict | None:
    """The JSON body, or None for 404. Other failures raise (the step answers 503 and is retried)."""
    response = await _http.get(url)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.json()


async def candidate_facts(candidate_id: str) -> dict | None:
    return await _get(f"{_urls['candidate']}/internal/candidates/{candidate_id}/resume")


async def structured_job(job_id: str) -> dict | None:
    return await _get(f"{_urls['enrichment']}/jobs/{job_id}/structured")


async def similarity(job_id: str, candidate_id: str) -> float | None:
    """Resume-to-job similarity, 0..1. OPTIONAL: not indexed (404) or the index unreachable -> None, and the
    score is the rule-based one. A missing nice-to-have never blocks or fails a hiring step."""
    try:
        response = await _http.get(f"{_urls['semantic']}/internal/similarity",
                                   params={"job_id": job_id, "candidate_id": candidate_id})
        if response.status_code == 200:
            return float(response.json()["similarity"])
        if response.status_code != 404:
            log.warning("semantic index answered %s: scoring without similarity", response.status_code)
    except httpx.HTTPError as exc:
        log.warning("semantic index unreachable (%s): scoring without similarity", type(exc).__name__)
    return None

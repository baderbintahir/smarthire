"""Calls to other services. Semantic index keeps no copy of their data beyond the vectors.

- Candidate (internal API, read-only, network-protected): the text of a parsed resume
- Application (public API, the USER's token forwarded): a job's applicants. Application decides who may
  see them (only the job's owner), so this service never needs its own permission rules for applicants."""

import httpx
from smarthire_common.errors import AppError, NotFoundError, ServiceUnavailableError

_http: httpx.AsyncClient | None = None
_urls: dict[str, str] = {}


def init_peers(candidate_url: str, application_url: str, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
    """transport: tests pass a fake (httpx.MockTransport) instead of the network."""
    global _http
    _http = httpx.AsyncClient(timeout=10.0, transport=transport)
    _urls.update(candidate=candidate_url.rstrip("/"), application=application_url.rstrip("/"))


async def close_peers() -> None:
    global _http
    if _http is not None:
        await _http.aclose()
    _http = None


async def _get(service: str, path: str, **kwargs) -> httpx.Response:
    try:
        return await _http.get(_urls[service] + path, **kwargs)
    except httpx.HTTPError as exc:
        raise ServiceUnavailableError(f"{service} is unavailable: {type(exc).__name__}") from None


async def resume_text(resume_id: str) -> dict:
    response = await _get("candidate", f"/internal/resumes/{resume_id}/text")
    if response.status_code == 404:
        raise NotFoundError("No parsed resume with this id", code="RESUME_NOT_FOUND")
    if response.is_error:
        raise ServiceUnavailableError(f"candidate answered {response.status_code}")
    return response.json()


async def applicants(job_id: str, authorization: str) -> list[dict]:
    """The job's applications, as the caller is allowed to see them. Application's 403/404 is passed on."""
    response = await _get("application", f"/jobs/{job_id}/applications", params={"limit": 200},
                          headers={"Authorization": authorization})
    if response.status_code in (403, 404):
        error = response.json().get("error", {})
        raise AppError(error.get("message", "Job not found"), code=error.get("code", "NOT_FOUND"),
                       http_status=response.status_code)
    if response.is_error:
        raise ServiceUnavailableError(f"application answered {response.status_code}")
    return response.json()["items"]

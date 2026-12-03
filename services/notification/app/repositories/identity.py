"""Identity's internal read API: where to send a user's email (events carry ids, never addresses)."""

import httpx


class IdentityClient:
    def __init__(self, base_url: str, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._http = httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=3.0, transport=transport)

    async def contact(self, user_id: str) -> dict | None:
        """{user_id, email, roles, status}, or None if there is no such user. Raises httpx.HTTPError if down."""
        response = await self._http.get(f"/internal/users/{user_id}/contact")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    async def aclose(self) -> None:
        await self._http.aclose()

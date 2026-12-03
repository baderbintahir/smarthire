"""Identity's activities (design v3.0): the steps of RegistrationWorkflow and RoleChangeWorkflow that touch
Identity's data. They run HERE, on identity-tq; the orchestrator's workflows call them by name only.

    create_user   RegistrationWorkflow's commit: user + roles + UserRegistered, one transaction
    grant_role    RoleChangeWorkflow's commit (grant): + RoleGranted
    revoke_role   RoleChangeWorkflow's commit (revoke): + RoleRevoked, every token of the user revoked

Each is safe to run twice (Temporal may repeat a step): the user id is made by the caller, role changes
are "ensure" operations, and an event is written only when the change really happened."""

import uuid

from smarthire_common.activities import step
from smarthire_common.db import session_scope
from smarthire_common.redis import get_redis

from app.api.users import to_user_out
from app.repositories import users as users_repo
from app.services import accounts, registration


class IdentityActivities:
    def __init__(self, settings) -> None:
        self._settings = settings

    @step("create_user")
    async def create_user(self, user: dict) -> dict:
        async with session_scope() as session:
            created, roles = await registration.create_user(
                session, id=uuid.UUID(user["id"]), email=user["email"], password_hash=user["password_hash"],
                full_name=user["full_name"], current_company=user.get("current_company"), roles=user["roles"])
            return to_user_out(created, users_repo.in_role_order(roles)).model_dump(mode="json")

    @step("grant_role")
    async def grant_role(self, user_id: str, role: str, granted_by: str | None) -> dict:
        async with session_scope() as session:
            user = await accounts.ensure_role(session, uuid.UUID(user_id), role,
                                              granted_by=uuid.UUID(granted_by) if granted_by else None)
            roles = await users_repo.get_roles(session, user.id)
            return to_user_out(user, roles).model_dump(mode="json")

    @step("revoke_role")
    async def revoke_role(self, user_id: str, role: str, revoked_by: str) -> dict:
        async with session_scope() as session:
            await accounts.ensure_revoked(session, get_redis(), uuid.UUID(user_id), role, revoked_by=uuid.UUID(revoked_by),
                                          ttl_seconds=self._settings.access_token_ttl_seconds)
        return {}

    def all(self) -> list:
        return [self.create_user, self.grant_role, self.revoke_role]

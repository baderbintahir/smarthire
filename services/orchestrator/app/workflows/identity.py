"""Identity's workflows (design v3.0, flows W1 and W2). Started by Identity by name.

RegistrationWorkflow   id workflow_id("register", sha256 of the email)
    commit: create_user (identity-tq, writes UserRegistered)  ->  create_candidate_profile (candidate-tq) if CANDIDATE
RoleChangeWorkflow     id workflow_id("role", user, role, "grant" | "revoke"), may run again later
    commit: grant_role / revoke_role (identity-tq, writes RoleGranted / RoleRevoked)  ->  candidate profile on
    a CANDIDATE grant

The public endpoints check the rules first (email taken, role held, last role) and answer 409/404
without starting anything; the commit steps check again inside their transaction."""

from temporalio import workflow

from app.workflows.base import CANDIDATE, COMMIT_RETRY, IDENTITY, CommitFirst, rejected, step


@workflow.defn
class RegistrationWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        user = self.committed
        if "CANDIDATE" in user["roles"]:
            await step("create_candidate_profile", CANDIDATE, user["id"])
        return "DONE"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        user = await self.run_commit(
            lambda: step("create_user", IDENTITY, params["user"], retry=COMMIT_RETRY))
        # The id is the email's hash, so a SECOND registration with the same email can attach to this
        # workflow while it runs. Its user id differs (made per request): it is a duplicate, not a retry
        if user["id"] != params["user"]["id"]:
            raise rejected(409, "EMAIL_ALREADY_REGISTERED", "This email is already registered")
        return user


@workflow.defn
class RoleChangeWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        if "revoked_by" not in params and params["role"] == "CANDIDATE":
            # a recruiter taking the CANDIDATE role gets a profile now
            await step("create_candidate_profile", CANDIDATE, params["user_id"])
        return "DONE"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        user_id, role = params["user_id"], params["role"]
        if "revoked_by" in params:
            return await self.run_commit(lambda: step("revoke_role", IDENTITY, user_id, role, params["revoked_by"],
                                                      retry=COMMIT_RETRY))
        return await self.run_commit(lambda: step("grant_role", IDENTITY, user_id, role, params["granted_by"],
                                                  retry=COMMIT_RETRY))

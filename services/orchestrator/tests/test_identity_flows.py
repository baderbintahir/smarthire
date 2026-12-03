"""RegistrationWorkflow and RoleChangeWorkflow (design v3.0): started by name like Identity does, with fake
Identity and Candidate activities. Facts are events written by Identity's activities, not tested here."""

import asyncio
import uuid

import pytest
import pytest_asyncio
from smarthire_common.errors import AppError
from smarthire_common.workflow_ids import workflow_id

from tests.harness import fake, no, running

pytestmark = pytest.mark.asyncio(loop_scope="module")


class FakeServices:
    def __init__(self) -> None:
        self.users: dict[str, dict] = {}  # id -> user
        self.profiles: list[str] = []
        self.profile_delay = 0.0

    @fake("create_user")
    async def create_user(self, user: dict) -> dict:
        if any(u["email"] == user["email"] and u["id"] != user["id"] for u in self.users.values()):
            raise no(409, "EMAIL_ALREADY_REGISTERED")
        return self.users.setdefault(user["id"], {k: user[k] for k in ("id", "email", "roles")})

    @fake("grant_role")
    async def grant_role(self, user_id: str, role: str, granted_by: str | None) -> dict:
        user = self.users[user_id]
        user["roles"] = sorted(set(user["roles"]) | {role})
        return user

    @fake("revoke_role")
    async def revoke_role(self, user_id: str, role: str, revoked_by: str) -> dict:
        user = self.users[user_id]
        user["roles"] = [r for r in user["roles"] if r != role]
        return {}

    @fake("create_candidate_profile")
    async def create_candidate_profile(self, candidate_id: str) -> dict:
        await asyncio.sleep(self.profile_delay)
        self.profiles.append(candidate_id)
        return {"candidate_id": candidate_id}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    f = FakeServices()
    async with running({"identity-tq": [f.create_user, f.grant_role, f.revoke_role],
                        "candidate-tq": [f.create_candidate_profile]}) as (starter, temporal):
        yield starter, f, temporal


def new_user(email: str, roles: list[str]) -> tuple[str, dict]:
    """(workflow id, input), as Identity's registration builds them."""
    user = {"id": str(uuid.uuid4()), "email": email, "password_hash": "$argon2id$x", "full_name": "Ana",
            "current_company": None, "roles": roles}
    return workflow_id("register", uuid.uuid4().hex), {"user": user}


async def register(starter, wid: str, body: dict) -> dict:
    return await starter.run("RegistrationWorkflow", id=wid, input=body,
                             same_request=lambda i, r: r["id"] == i["user"]["id"],
                             duplicate=("EMAIL_ALREADY_REGISTERED", "This email is already registered"))


async def finished(temporal, wid: str) -> str:
    return await temporal.get_workflow_handle(wid).result()


async def test_register_a_candidate(setup):
    starter, f, temporal = setup
    wid, body = new_user("ana@example.com", ["CANDIDATE"])
    assert (await register(starter, wid, body))["id"] == body["user"]["id"]
    assert await finished(temporal, wid) == "DONE"
    assert body["user"]["id"] in f.profiles


async def test_a_recruiter_gets_no_candidate_profile(setup):
    starter, f, temporal = setup
    wid, body = new_user("rita@example.com", ["RECRUITER"])
    await register(starter, wid, body)
    assert await finished(temporal, wid) == "DONE"
    assert body["user"]["id"] not in f.profiles


async def test_email_taken_is_409_and_nothing_follows(setup):
    starter, f, temporal = setup
    wid, first = new_user("taken@example.com", ["CANDIDATE"])
    await register(starter, wid, first)
    await finished(temporal, wid)
    wid2, second = new_user("taken@example.com", ["CANDIDATE"])  # another request, another workflow id
    with pytest.raises(AppError) as caught:
        await register(starter, wid2, second)
    assert (caught.value.http_status, caught.value.code) == (409, "EMAIL_ALREADY_REGISTERED")
    assert await finished(temporal, wid2) == "REJECTED"
    assert second["user"]["id"] not in f.profiles


async def test_a_second_registration_attaching_to_a_running_one_is_409(setup):
    """Same email hash = same workflow id: the second request attaches, but it is not a retry."""
    starter, f, temporal = setup
    f.profile_delay = 2.0  # keep the first workflow running while the second request comes in
    try:
        wid, first = new_user("race@example.com", ["CANDIDATE"])
        _, second = new_user("race@example.com", ["CANDIDATE"])
        await register(starter, wid, first)
        with pytest.raises(AppError) as caught:
            await register(starter, wid, second)
        assert caught.value.code == "EMAIL_ALREADY_REGISTERED"
        assert await finished(temporal, wid) == "DONE"
    finally:
        f.profile_delay = 0.0


async def test_grant_revoke_grant_runs_again_each_time(setup):
    starter, f, temporal = setup
    wid, body = new_user("multi@example.com", ["RECRUITER"])
    await register(starter, wid, body)
    user_id = body["user"]["id"]
    grant_id, revoke_id = workflow_id("role", user_id, "CANDIDATE", "grant"), workflow_id("role", user_id, "CANDIDATE", "revoke")
    grant = {"user_id": user_id, "role": "CANDIDATE", "granted_by": None}
    revoke = {"user_id": user_id, "role": "CANDIDATE", "revoked_by": str(uuid.uuid4())}

    result = await starter.run("RoleChangeWorkflow", id=grant_id, input=grant, rerunnable=True)
    assert "CANDIDATE" in result["roles"]
    assert await finished(temporal, grant_id) == "DONE"
    assert user_id in f.profiles  # taking the CANDIDATE role creates the profile
    await starter.run("RoleChangeWorkflow", id=revoke_id, input=revoke, rerunnable=True)
    assert await finished(temporal, revoke_id) == "DONE"
    assert "CANDIDATE" not in f.users[user_id]["roles"]
    await starter.run("RoleChangeWorkflow", id=grant_id, input=grant, rerunnable=True)  # the same id, a new run
    assert await finished(temporal, grant_id) == "DONE"
    assert "CANDIDATE" in f.users[user_id]["roles"]
    assert f.profiles.count(user_id) == 2  # the profile step ran in both grants (it is idempotent)

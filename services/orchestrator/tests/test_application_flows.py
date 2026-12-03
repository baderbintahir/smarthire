"""ApplicationWorkflow and ApplicationActionWorkflow (design v3.0), started by name like Application does, with
fake Application and Scoring activities. Events and emails come from the activities (not tested here)."""

import asyncio
import uuid

import pytest
import pytest_asyncio
from smarthire_common.errors import AppError
from smarthire_common.workflow_ids import workflow_id

from tests.harness import fake, no, running

pytestmark = pytest.mark.asyncio(loop_scope="module")


class Fakes:
    def __init__(self) -> None:
        self.applications: dict[str, dict] = {}
        self.scores: dict[str, float | None] = {}
        self.score_error: dict[str, Exception] = {}  # application id -> what score_application raises

    def answer(self, app_id: str) -> dict:
        return {"application": self.applications[app_id],
                "context": {"job_title": "SRE", "recruiter_id": "r", "min_experience_years": 2}}

    @fake("submit")
    async def submit(self, application: dict) -> dict:
        existing = next((a for a in self.applications.values()
                         if a["job_id"] == application["job_id"] and a["candidate_id"] == application["candidate_id"]), None)
        if existing and existing["id"] != application["id"]:
            raise no(409, "ALREADY_APPLIED")
        self.applications.setdefault(application["id"], {**application, "status": "SUBMITTED", "version": 1})
        return self.answer(application["id"])

    @fake("score_application")
    async def score_application(self, request: dict) -> dict:
        if request["application_id"] in self.score_error:
            raise self.score_error[request["application_id"]]
        return {"score": 82.5, "breakdown": {}}

    @fake("record_score_and_advance")
    async def record_score_and_advance(self, application_id: str, score: float | None) -> dict:
        self.scores[application_id] = score
        application = self.applications[application_id]
        advanced = application["status"] == "SUBMITTED"
        application["status"] = "SCREENING" if advanced else application["status"]
        return {"advanced": advanced}

    async def _act(self, application_id: str, status: str) -> dict:
        self.applications[application_id]["status"] = status
        return self.answer(application_id)

    @fake("change_stage")
    async def change_stage(self, application_id: str, to_stage: str, version: int, reason, actor_id: str) -> dict:
        return await self._act(application_id, "IN_PROGRESS")

    @fake("decide")
    async def decide(self, application_id: str, decision: str, version: int, reason, actor_id: str) -> dict:
        return await self._act(application_id, decision)

    @fake("withdraw")
    async def withdraw(self, application_id: str) -> dict:
        return await self._act(application_id, "WITHDRAWN")


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    f = Fakes()
    async with running({"application-tq": [f.submit, f.record_score_and_advance, f.change_stage, f.decide, f.withdraw],
                        "scoring-tq": [f.score_application]}) as (starter, temporal):
        yield starter, f, temporal


def new_application(job_id=None, candidate_id=None) -> dict:
    return {"id": str(uuid.uuid4()), "job_id": job_id or str(uuid.uuid4()), "candidate_id": candidate_id or str(uuid.uuid4()),
            "candidate_name": "Jane"}


def workflow_of(application: dict) -> str:
    return workflow_id("application", application["job_id"], application["candidate_id"])


async def apply(starter, application: dict) -> dict:
    return await starter.run("ApplicationWorkflow", id=workflow_of(application), input={"application": application},
                             same_request=lambda i, r: r["application"]["id"] == i["application"]["id"],
                             duplicate=("ALREADY_APPLIED", "You have already applied to this job"))


async def test_apply_scores_and_screens(setup):
    starter, f, temporal = setup
    application = new_application()
    assert (await apply(starter, application))["application"]["status"] == "SUBMITTED"  # the 202 body
    assert await temporal.get_workflow_handle(workflow_of(application)).result() == "SCREENING"
    assert f.scores[application["id"]] == 82.5


async def test_unscorable_is_pending_manual(setup):
    starter, f, temporal = setup
    application = new_application()
    f.score_error[application["id"]] = no(422, "CANNOT_SCORE")
    await apply(starter, application)
    assert await temporal.get_workflow_handle(workflow_of(application)).result() == "PENDING_MANUAL"
    assert f.scores[application["id"]] is None  # the step itself writes the SystemFailure event


async def test_another_apply_for_the_same_job_is_409(setup):
    starter, f, temporal = setup
    first = new_application()
    f.score_error[first["id"]] = RuntimeError("resume not parsed yet")  # keep it running (retried)
    await apply(starter, first)
    second = new_application(first["job_id"], first["candidate_id"])  # another Idempotency-Key: another id
    with pytest.raises(AppError) as caught:
        await apply(starter, second)
    assert (caught.value.http_status, caught.value.code) == (409, "ALREADY_APPLIED")
    retry = await apply(starter, first)  # the SAME apply again: attaches and gets the first answer
    assert retry["application"]["id"] == first["id"]
    await temporal.get_workflow_handle(workflow_of(first)).terminate("test done")


async def test_withdraw_stops_scoring(setup):
    starter, f, temporal = setup
    application = new_application()
    f.score_error[application["id"]] = RuntimeError("resume not parsed yet")  # scoring keeps waiting...
    await apply(starter, application)
    await asyncio.sleep(1)
    answer = await starter.run("ApplicationActionWorkflow", id=workflow_id("withdraw", application["id"]),
                               input={"application_id": application["id"]})
    assert answer["application"]["status"] == "WITHDRAWN"
    assert await temporal.get_workflow_handle(workflow_of(application)).result() == "WITHDRAWN"  # ...until told to stop


async def test_decision_commits_through_the_action_workflow(setup):
    starter, f, temporal = setup
    application = new_application()
    await apply(starter, application)
    await temporal.get_workflow_handle(workflow_of(application)).result()
    wid = workflow_id("decision", application["id"])
    answer = await starter.run("ApplicationActionWorkflow", id=wid, input={
        "application_id": application["id"], "decision": "HIRED", "version": 2, "reason": None,
        "actor_id": str(uuid.uuid4())})
    assert answer["application"]["status"] == "HIRED"
    assert await temporal.get_workflow_handle(wid).result() == "DONE"

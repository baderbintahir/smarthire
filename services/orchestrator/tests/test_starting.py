"""Starting workflows BY NAME (design v3.0): the spike's five checks, through the chassis WorkflowStarter (what
every service uses) and named activities on a fake service's task queue, against a real local Temporal."""

import asyncio

import pytest
import pytest_asyncio
from smarthire_common import activities as chassis_activities
from smarthire_common.codec import ENCODING
from smarthire_common.errors import AppError, StillProcessingError, WorkflowsUnavailableError
from smarthire_common.workflow_ids import workflow_id
from smarthire_common.workflows import WorkflowStarter
from temporalio import activity
from temporalio.api.common.v1 import WorkflowExecution
from temporalio.api.workflowservice.v1 import GetWorkflowExecutionHistoryRequest

from app.config import Settings
from app.workflows import base
from tests.harness import fake, no, running
from tests.sample_workflows import THINGS, ThingWorkflow

pytestmark = pytest.mark.asyncio(loop_scope="module")


class FakeThings:
    """A fake service's activities; records every attempt like a real service's DB would see them."""

    def __init__(self) -> None:
        self.made: dict[str, dict] = {}
        self.thing_calls: list[tuple[str, int]] = []  # (id, attempt)
        self.after: list[str] = []
        self.fail_next = 0
        self.delay = 0.0

    @fake("make_thing")
    async def make_thing(self, params: dict) -> dict:
        self.thing_calls.append((params["id"], activity.info().attempt))
        if self.fail_next:
            self.fail_next -= 1
            raise RuntimeError("database down")  # anything but a business "no": retried
        if self.delay:
            await asyncio.sleep(self.delay)
        if params["name"] == "duplicate":
            raise no(409, "DUPLICATE_THING", {"id": params["id"]})
        return self.made.setdefault(params["id"], {"id": params["id"], "name": params["name"]})

    @fake("after_thing")
    async def after_thing(self, thing_id: str) -> dict:
        self.after.append(thing_id)
        return {}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    things = FakeThings()
    async with running({THINGS: [things.make_thing, things.after_thing]}, workflows=[ThingWorkflow]) as (starter, temporal):
        yield starter, things, temporal


def thing_id(name: str) -> str:
    return workflow_id("thing", name)


async def make(starter, name: str, kind: str = "book") -> dict:
    return await starter.run("ThingWorkflow", id=thing_id(name), input={"id": name, "name": kind})


async def test_the_business_error_type_is_the_chassis_one():
    assert base.BUSINESS_ERROR == chassis_activities.BUSINESS_ERROR  # the workflows can't import the chassis' copy


async def test_commit_answers_and_follow_up_runs(setup):
    starter, things, temporal = setup
    assert await make(starter, "a") == {"id": "a", "name": "book"}
    assert await temporal.get_workflow_handle(thing_id("a")).result() == "DONE"
    assert "a" in things.after


async def test_business_error_reaches_the_caller_and_ends_the_workflow(setup):
    starter, things, temporal = setup
    with pytest.raises(AppError) as caught:
        await make(starter, "dup", kind="duplicate")
    assert (caught.value.http_status, caught.value.code, caught.value.details) == (409, "DUPLICATE_THING", {"id": "dup"})
    assert await temporal.get_workflow_handle(thing_id("dup")).result() == "REJECTED"
    assert "dup" not in things.after  # no follow-up after a rejected commit


async def test_same_request_twice_meets_one_workflow_and_commits_once(setup):
    starter, things, _ = setup
    things.delay = 1.0  # keep the commit busy so the three calls really overlap
    try:
        answers = await asyncio.gather(*(make(starter, "p") for _ in range(3)))
    finally:
        things.delay = 0.0
    assert answers == [{"id": "p", "name": "book"}] * 3
    assert [i for i, _ in things.thing_calls].count("p") == 1  # the commit activity ran once


async def test_a_failing_step_is_retried_by_temporal(setup):
    starter, things, _ = setup
    things.fail_next = 2  # two failures, then success
    assert await make(starter, "retry") == {"id": "retry", "name": "book"}
    assert [attempt for i, attempt in things.thing_calls if i == "retry"] == [1, 2, 3]


async def test_no_answer_in_time_is_still_processing_then_finishes(setup):
    starter, things, temporal = setup
    things.delay = 7.0  # longer than commit_wait_seconds (5)
    try:
        with pytest.raises(StillProcessingError):
            await make(starter, "slow")
    finally:
        things.delay = 0.0
    assert await temporal.get_workflow_handle(thing_id("slow")).result() == "DONE"  # it finished anyway
    assert "slow" in things.made


async def test_temporal_unreachable_is_workflows_unavailable():
    starter = WorkflowStarter(Settings(temporal_enabled=False))  # never connected
    with pytest.raises(WorkflowsUnavailableError) as caught:
        await starter.run("ThingWorkflow", id=thing_id("never"), input={"id": "never", "name": "x"})
    assert caught.value.http_status == 503


async def test_temporal_stores_only_ciphertext(setup):
    starter, _, temporal = setup
    await make(starter, "secret", kind="a very private name")
    history = await temporal.workflow_service.get_workflow_execution_history(GetWorkflowExecutionHistoryRequest(
        namespace=temporal.namespace, execution=WorkflowExecution(workflow_id=thing_id("secret"))))
    started = history.history.events[0].workflow_execution_started_event_attributes
    payload = started.input.payloads[0]
    assert payload.metadata["encoding"] == ENCODING
    assert b"private" not in payload.data


async def test_a_retry_after_the_workflow_finished_gets_the_same_answer_without_a_second_run(setup):
    """A caller whose answer was lost retries after the workflow already finished: it gets the stored
    answer, and the follow-up steps do not run again."""
    starter, things, temporal = setup
    first = await make(starter, "done")
    assert await temporal.get_workflow_handle(thing_id("done")).result() == "DONE"
    assert await make(starter, "done") == first
    assert things.after.count("done") == 1  # the follow-up ran once
    with pytest.raises(AppError):
        await make(starter, "dup2", kind="duplicate")
    await temporal.get_workflow_handle(thing_id("dup2")).result()
    with pytest.raises(AppError) as again:  # a stored "no" is answered again too
        await make(starter, "dup2", kind="duplicate")
    assert again.value.http_status == 409


async def test_a_finished_workflow_answering_another_request_is_409(setup):
    starter, _, temporal = setup
    await make(starter, "mine")
    await temporal.get_workflow_handle(thing_id("mine")).result()  # finished: only then is same_request asked
    with pytest.raises(AppError) as caught:
        await starter.run("ThingWorkflow", id=thing_id("mine"), input={"id": "mine", "name": "book"},
                          same_request=lambda request, stored: False, duplicate=("ALREADY_MADE", "Made by someone else"))
    assert (caught.value.http_status, caught.value.code) == (409, "ALREADY_MADE")

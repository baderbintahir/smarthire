"""AssistantRankingWorkflow (Phase 16, design v3.0) with fake assistant activities."""

import uuid

import pytest
import pytest_asyncio
from smarthire_common.workflow_ids import workflow_id

from tests.harness import fake, no, running

pytestmark = pytest.mark.asyncio(loop_scope="module")


class Fakes:
    def __init__(self) -> None:
        self.batches: list[tuple[str, int]] = []
        self.finished: list[str] = []
        self.failed: list[str] = []
        self.broken_batches: set[int] = set()

    @fake("create_assistant_job")
    async def create_assistant_job(self, job: dict) -> dict:
        return {"id": job["_id"], "batches": 3}

    @fake("rank_batch")
    async def rank_batch(self, job_id: str, batch: int) -> dict:
        if batch in self.broken_batches:
            raise no(422, "BAD_BATCH")
        self.batches.append((job_id, batch))
        return {"ranked": 1}

    @fake("finish_assistant_job")
    async def finish_assistant_job(self, job_id: str) -> dict:
        self.finished.append(job_id)
        return {"status": "SUCCEEDED"}

    @fake("fail_assistant_job")
    async def fail_assistant_job(self, job_id: str, reason: str) -> dict:
        self.failed.append(job_id)
        return {"status": "FAILED"}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    f = Fakes()
    async with running({"assistant-tq": [f.create_assistant_job, f.rank_batch, f.finish_assistant_job,
                                         f.fail_assistant_job]}) as (starter, temporal):
        yield starter, f, temporal


async def rank(starter, job_id: str) -> dict:
    return await starter.run("AssistantRankingWorkflow", id=workflow_id("assistant-job", job_id),
                             input={"job": {"_id": job_id}})


async def test_ranking_runs_every_batch_then_finishes(setup):
    starter, f, temporal = setup
    job_id = str(uuid.uuid4())
    assert await rank(starter, job_id) == {"id": job_id, "batches": 3}
    assert await temporal.get_workflow_handle(workflow_id("assistant-job", job_id)).result() == "SUCCEEDED"
    assert [b for j, b in f.batches if j == job_id] == [0, 1, 2] and f.finished == [job_id]


async def test_a_batch_that_cannot_be_ranked_fails_the_job(setup):
    starter, f, temporal = setup
    job_id = str(uuid.uuid4())
    f.broken_batches.add(1)  # a business "no" (422): not retried
    await rank(starter, job_id)
    assert await temporal.get_workflow_handle(workflow_id("assistant-job", job_id)).result() == "FAILED"
    assert f.failed == [job_id]
    f.broken_batches.clear()

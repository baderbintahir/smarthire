"""Phase 16: AssistantUsageWorkflow and AssistantRankingWorkflow through POST /actions, against a real local
Temporal dev server and fake Assistant and Analytics services."""

import json
import os
import uuid

import httpx
import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric import rsa
from smarthire_common.service_auth import ServiceTokenSigner
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from app.codec import encrypted_converter
from app.config import Settings
from app.main import create_app
from app.steps import ServiceSteps
from app.workflows import WORKFLOWS

pytestmark = pytest.mark.asyncio(loop_scope="module")
TASK_QUEUE = "assistant-flows-tq"


class Fakes:
    def __init__(self) -> None:
        self.facts: list[dict] = []
        self.batches: list[tuple[str, int]] = []
        self.finished: list[str] = []
        self.failed: list[str] = []
        self.broken_batches: set[int] = set()

    async def handler(self, request: httpx.Request) -> httpx.Response:
        host, parts = request.url.host, request.url.path.split("/")
        body = json.loads(request.content) if request.content else {}
        if host == "analytics":
            self.facts.append(body)
            return httpx.Response(200, json={"recorded": True})
        if host == "assistant":
            if len(parts) == 3:  # POST /internal/assistant-jobs: the commit
                return httpx.Response(200, json={"id": body["_id"], "batches": 3})
            job_id, step = parts[3], parts[4]
            if step == "batches":
                if int(parts[5]) in self.broken_batches:
                    return httpx.Response(422, json={"error": {"code": "BAD_BATCH", "message": "bad"}})
                self.batches.append((job_id, int(parts[5])))
                return httpx.Response(200, json={"ranked": 1})
            (self.finished if step == "finish" else self.failed).append(job_id)
            return httpx.Response(200, json={"status": "DONE"})
        return httpx.Response(404)


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    env = await WorkflowEnvironment.start_local(data_converter=encrypted_converter(os.urandom(32)))
    fakes = Fakes()
    signer = ServiceTokenSigner(rsa.generate_private_key(public_exponent=65537, key_size=2048))
    steps = ServiceSteps({"assistant": "http://assistant", "analytics": "http://analytics"}, signer,
                         httpx.AsyncClient(transport=httpx.MockTransport(fakes.handler)))
    settings = Settings(service_name="orchestrator", task_queue=TASK_QUEUE, temporal_enabled=False)
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=WORKFLOWS, activities=[steps.call_service]):
        app = create_app(settings, signer=signer, temporal_client=env.client)
        async with app.router.lifespan_context(app), httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://orchestrator") as client:
            yield client, fakes, env.client
    await env.shutdown()


async def test_usage_fact_is_recorded_once(setup):
    client, fakes, temporal = setup
    message_id = str(uuid.uuid4())
    body = {"key": {"message_id": message_id}, "input": {"role": "CANDIDATE", "intent": "fit_check"}}
    for _ in range(2):  # a retry gets the stored answer, no second fact
        assert (await client.post("/actions/record-assistant-usage", json=body)).status_code == 200
    assert await temporal.get_workflow_handle(f"assistant-usage-{message_id}").result() == "DONE"
    mine = [f for f in fakes.facts if f["fact_id"].startswith(f"assistant-usage-{message_id}:")]
    assert len(mine) == 1 and mine[0]["kind"] == "AssistantQueryCompleted" and mine[0]["data"]["intent"] == "fit_check"


async def test_ranking_runs_every_batch_then_finishes(setup):
    client, fakes, temporal = setup
    job_id = str(uuid.uuid4())
    r = await client.post("/actions/rank-applicants", json={"key": {"assistant_job_id": job_id},
                                                            "input": {"job": {"_id": job_id}}})
    assert r.status_code == 200 and r.json()["result"] == {"id": job_id, "batches": 3}
    assert await temporal.get_workflow_handle(f"assistant-job-{job_id}").result() == "SUCCEEDED"
    assert [b for j, b in fakes.batches if j == job_id] == [0, 1, 2] and fakes.finished == [job_id]


async def test_a_batch_that_cannot_be_ranked_fails_the_job(setup):
    client, fakes, temporal = setup
    job_id = str(uuid.uuid4())
    fakes.broken_batches.add(1)  # a business "no" (422): not retried
    await client.post("/actions/rank-applicants", json={"key": {"assistant_job_id": job_id}, "input": {"job": {"_id": job_id}}})
    assert await temporal.get_workflow_handle(f"assistant-job-{job_id}").result() == "FAILED"
    assert fakes.failed == [job_id]
    fakes.broken_batches.clear()

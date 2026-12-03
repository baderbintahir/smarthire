"""JobPublishingWorkflow (the saga) and JobClosingWorkflow (design v3.0), started by name like Job does, with
fake Job, Enrichment, Semantic index and Application activities."""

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
        self.jobs: dict[str, dict] = {}
        self.structured: set[tuple[str, int]] = set()
        self.deleted: list[tuple[str, int]] = []
        self.replica: dict[str, list[str]] = {}  # job id -> statuses synced, in order
        self.failed_reasons: dict[str, str] = {}
        self.enrichment_down: set[str] = set()  # job ids whose enrichment always fails
        self.ready_error: dict[str, Exception] = {}  # job id -> what mark_ready raises
        self.closed_replicas: list[str] = []
        self.vectors: set[tuple[str, int]] = set()
        self.deleted_vectors: list[tuple[str, int]] = []
        self.closed_vectors: list[str] = []

    def job(self, status="DRAFT") -> str:
        job_id = str(uuid.uuid4())
        self.jobs[job_id] = {"job_id": job_id, "recruiter_id": str(uuid.uuid4()), "title": "SRE", "status": status,
                             "version": 1, "stages": ["Interview"], "eligibility_rules": {}, "application_limit": None,
                             "deadline": None, "description": "Run Kafka in production", "required_skills": ["kafka"]}
        return job_id

    def _move(self, job_id: str, status: str) -> dict:
        job = self.jobs[job_id]
        job["status"], job["version"] = status, job["version"] + 1
        return dict(job)

    # Job (job-tq)
    @fake("request_publish")
    async def request_publish(self, job_id: str, expected_version: int, content: dict | None, stages: list | None) -> dict:
        if self.jobs[job_id]["version"] != expected_version:
            raise no(409, "VERSION_CONFLICT")
        return self._move(job_id, "PROCESSING")

    @fake("mark_ready")
    async def mark_ready(self, job_id: str, version: int) -> dict:
        if job_id in self.ready_error:
            raise self.ready_error[job_id]
        return self._move(job_id, "READY")

    @fake("mark_failed")
    async def mark_failed(self, job_id: str, version: int, reason: str) -> dict:
        self.failed_reasons[job_id] = reason
        return self._move(job_id, "FAILED")

    @fake("close_job")
    async def close_job(self, job_id: str, expected_version: int) -> dict:
        return self._move(job_id, "CLOSED")

    # Job enrichment (enrichment-tq)
    @fake("build_structured_job")
    async def build_structured_job(self, job_id: str, version: int, description: str, required_skills: list) -> dict:
        if job_id in self.enrichment_down:
            raise RuntimeError("enrichment down")
        self.structured.add((job_id, version))
        return {"skills": ["kafka"]}

    @fake("delete_structured_job")
    async def delete_structured_job(self, job_id: str, version: int) -> dict:
        self.deleted.append((job_id, version))
        return {}

    # Semantic index (semantic-tq)
    @fake("index_job_vector")
    async def index_job_vector(self, job_id: str, version: int, content: dict) -> dict:
        self.vectors.add((job_id, version))
        return {"job_id": job_id, "version": version}

    @fake("delete_job_vector")
    async def delete_job_vector(self, job_id: str, version: int) -> dict:
        self.deleted_vectors.append((job_id, version))
        return {}

    @fake("close_job_vectors")
    async def close_job_vectors(self, job_id: str) -> dict:
        self.closed_vectors.append(job_id)
        return {"status": "CLOSED"}

    # Application (application-tq)
    @fake("sync_job_replica")
    async def sync_job_replica(self, snapshot: dict) -> dict:
        self.replica.setdefault(snapshot["job_id"], []).append(snapshot["status"])
        return {"updated": True}

    @fake("close_job_applications")
    async def close_job_applications(self, job_id: str, version: int) -> dict:
        self.closed_replicas.append(job_id)
        return {"closed": [{"application_id": str(uuid.uuid4()), "candidate_id": str(uuid.uuid4())}]}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    f = Fakes()
    async with running({
        "job-tq": [f.request_publish, f.mark_ready, f.mark_failed, f.close_job],
        "enrichment-tq": [f.build_structured_job, f.delete_structured_job],
        "semantic-tq": [f.index_job_vector, f.delete_job_vector, f.close_job_vectors],
        "application-tq": [f.sync_job_replica, f.close_job_applications],
    }) as (starter, temporal):
        yield starter, f, temporal


async def publish(starter, temporal, job_id: str) -> tuple[dict | AppError, str | None]:
    wid = workflow_id("publish-job", job_id, 1)
    try:
        answer = await starter.run("JobPublishingWorkflow", id=wid, input={"job_id": job_id, "expected_version": 1})
    except AppError as err:
        return err, None
    return answer, await temporal.get_workflow_handle(wid).result()


async def test_publish_makes_the_job_ready_everywhere(setup):
    starter, f, temporal = setup
    job_id = f.job()
    answer, result = await publish(starter, temporal, job_id)
    assert answer["status"] == "PROCESSING"  # the caller's 202
    assert result == "READY"
    assert f.replica[job_id] == ["PROCESSING", "READY"]  # nobody applied while it was processing
    assert (job_id, 2) in f.structured and (job_id, 2) in f.vectors  # searchable before READY


async def test_failures_end_in_failed_with_compensation(setup):
    """Enrichment down: FAILED, nothing to undo. mark_ready failing after the document was stored: the
    document and vector are deleted again (compensation), then FAILED. Both run at once (~15 s of retries)."""
    starter, f, temporal = setup
    no_enrichment, no_ready = f.job(), f.job()
    f.enrichment_down.add(no_enrichment)
    f.ready_error[no_ready] = RuntimeError("job database down")
    (_, first), (_, second) = await asyncio.gather(publish(starter, temporal, no_enrichment),
                                                   publish(starter, temporal, no_ready))
    assert first == "FAILED" and second == "FAILED"
    assert f.deleted == [(no_ready, 2)]  # only the one whose document was stored...
    assert f.deleted_vectors == [(no_ready, 2)]  # ...and whose vector was written
    assert f.replica[no_enrichment] == ["PROCESSING", "FAILED"]
    assert "mark_ready failed" in f.failed_reasons[no_ready]  # goes into JobPublishFailed (the recruiter's email)


async def test_a_superseded_run_stops_quietly(setup):
    starter, f, temporal = setup
    job_id = f.job()
    f.ready_error[job_id] = no(409, "STALE_JOB_VERSION")  # the job was edited meanwhile
    _, result = await publish(starter, temporal, job_id)
    assert result == "SUPERSEDED"
    assert f.deleted[-1] == (job_id, 2)  # its document is undone
    assert job_id not in f.failed_reasons  # not a failure: a newer run owns the job


async def test_a_version_conflict_at_commit_is_409(setup):
    starter, f, temporal = setup
    job_id = f.job()
    f.jobs[job_id]["version"] = 5  # someone saved after the recruiter loaded the job
    error, _ = await publish(starter, temporal, job_id)
    assert (error.http_status, error.code) == (409, "VERSION_CONFLICT")
    assert job_id not in f.replica


async def test_close_closes_the_applications(setup):
    starter, f, temporal = setup
    job_id = f.job(status="READY")
    wid = workflow_id("close-job", job_id)
    answer = await starter.run("JobClosingWorkflow", id=wid, input={"job_id": job_id, "expected_version": 1})
    assert answer["status"] == "CLOSED"
    assert await temporal.get_workflow_handle(wid).result() == "DONE"
    assert f.closed_replicas == [job_id]
    assert f.closed_vectors == [job_id]  # leaves semantic retrieval

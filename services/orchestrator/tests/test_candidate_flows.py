"""ResumeProcessingWorkflow (design v3.0) with fake Candidate, candidate-parser and semantic index activities."""

import uuid

import pytest
import pytest_asyncio
from smarthire_common.errors import AppError
from smarthire_common.workflow_ids import workflow_id

from tests.harness import fake, no, running

pytestmark = pytest.mark.asyncio(loop_scope="module")


class FakeCandidate:
    def __init__(self) -> None:
        self.resumes: dict[str, dict] = {}
        self.unreadable: set[str] = set()
        self.profiles: set[str] = set()
        self.indexed: list[str] = []
        self.index_broken: set[str] = set()
        self.failures: list[tuple[str, str]] = []  # (resume id, source)

    @fake("register_resume")
    async def register_resume(self, resume: dict) -> dict:
        if resume["candidate_id"] not in self.profiles:
            raise no(404, "CANDIDATE_NOT_FOUND")
        return self.resumes.setdefault(resume["id"], {**resume, "status": "UPLOADED"})

    @fake("parse_resume")
    async def parse_resume(self, resume_id: str) -> dict:
        resume = self.resumes[resume_id]
        if resume_id in self.unreadable:
            resume["status"] = "FAILED"
            raise no(422, "RESUME_UNREADABLE")
        resume["status"] = "PARSED"
        return {"status": "PARSED"}

    @fake("index_resume")
    async def index_resume(self, resume_id: str) -> dict:
        if resume_id in self.index_broken:
            raise no(422, "BROKEN")  # stands in for "gave up after an hour": the step fails for good
        self.indexed.append(resume_id)
        return {"chunks": 1}

    @fake("record_resume_failure")
    async def record_resume_failure(self, resume_id: str, source: str) -> dict:
        self.failures.append((resume_id, source))
        return {}


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def setup():
    f = FakeCandidate()
    async with running({"candidate-tq": [f.register_resume, f.record_resume_failure], "resume-tq": [f.parse_resume],
                        "semantic-tq": [f.index_resume]}) as (starter, temporal):
        yield starter, f, temporal


def new_resume(f, *, profile=True) -> tuple[str, dict]:
    candidate_id, resume_id = str(uuid.uuid4()), str(uuid.uuid4())
    if profile:
        f.profiles.add(candidate_id)
    resume = {"id": resume_id, "candidate_id": candidate_id, "object_key": f"{candidate_id}/{resume_id}",
              "file_name": "cv.pdf", "content_type": "application/pdf", "size_bytes": 1234}
    return resume_id, {"resume": resume}


async def upload(starter, resume_id: str, body: dict) -> dict:
    return await starter.run("ResumeProcessingWorkflow", id=workflow_id("resume", resume_id), input=body)


async def result(temporal, resume_id: str) -> str:
    return await temporal.get_workflow_handle(workflow_id("resume", resume_id)).result()


async def test_upload_is_registered_parsed_and_indexed(setup):
    starter, f, temporal = setup
    resume_id, body = new_resume(f)
    assert (await upload(starter, resume_id, body))["status"] == "UPLOADED"  # the caller's 202 body
    assert await result(temporal, resume_id) == "PARSED"
    assert f.resumes[resume_id]["status"] == "PARSED" and resume_id in f.indexed


async def test_unreadable_file_ends_without_retries(setup):
    starter, f, temporal = setup
    resume_id, body = new_resume(f)
    f.unreadable.add(resume_id)
    await upload(starter, resume_id, body)
    assert await result(temporal, resume_id) == "UNREADABLE"
    assert not [r for r, _ in f.failures if r == resume_id]  # a bad file is the candidate's problem, not a failure


async def test_indexing_given_up_is_reported_as_a_failure(setup):
    starter, f, temporal = setup
    resume_id, body = new_resume(f)
    f.index_broken.add(resume_id)
    await upload(starter, resume_id, body)
    assert await result(temporal, resume_id) == "PARSED_NOT_INDEXED"
    assert (resume_id, "semantic_index") in f.failures  # counted in Analytics' failures


async def test_no_profile_is_404_and_nothing_is_parsed(setup):
    starter, f, temporal = setup
    resume_id, body = new_resume(f, profile=False)
    with pytest.raises(AppError) as caught:
        await upload(starter, resume_id, body)
    assert (caught.value.http_status, caught.value.code) == (404, "CANDIDATE_NOT_FOUND")
    assert await result(temporal, resume_id) == "REJECTED"

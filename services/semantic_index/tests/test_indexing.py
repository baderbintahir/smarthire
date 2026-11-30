"""The workflow steps on a real Qdrant: every one safe to run twice, and late (out-of-order) steps never
remove newer data."""

import uuid

import pytest
from smarthire_common.errors import NotFoundError
from uuid6 import uuid7

from app.repositories import peers, vectors
from app.services import indexing, search

JOB = str(uuid.uuid4())
RECRUITER = str(uuid.uuid4())


@pytest.fixture
async def ready(qdrant, embedder):
    await vectors.ensure_collections(embedder.size)


async def index_job(version: int, description: str = "Build Python APIs with FastAPI and Postgres"):
    return await indexing.index_job(JOB, version, recruiter_id=RECRUITER, title="Backend Engineer",
                                    description=description, required_skills=["python", "fastapi"])


async def job_versions(qdrant) -> list[int]:
    points, _ = await qdrant.scroll("jobs", limit=10)
    return sorted(p.payload["version"] for p in points)


async def test_indexing_a_job_twice_keeps_one_point(ready, qdrant):
    await index_job(2)
    await index_job(2)  # a repeated step
    assert await job_versions(qdrant) == [2]


async def test_a_new_version_replaces_older_ones_but_a_late_old_one_removes_nothing(ready, qdrant):
    await index_job(2)
    await index_job(4)  # the job was edited and re-published
    assert await job_versions(qdrant) == [4]
    await index_job(2)  # the old workflow's step arrives late
    assert await job_versions(qdrant) == [2, 4]  # it can't delete the newer version...
    await vectors.delete_job_version(JOB, 2)  # ...and its compensation removes only its own
    assert await job_versions(qdrant) == [4]
    assert (await vectors.latest_job(JOB)).payload["version"] == 4


async def test_closing_marks_the_job_closed(ready, qdrant):
    await index_job(2)
    await vectors.set_job_status(JOB, "CLOSED")
    points, _ = await qdrant.scroll("jobs", limit=10)
    assert [p.payload["status"] for p in points] == ["CLOSED"]


def fake_resume(monkeypatch, texts: dict[str, tuple[str, str]]):
    """resume_id -> (candidate_id, text), instead of the Candidate service."""
    async def resume_text(resume_id):
        if resume_id not in texts:
            raise NotFoundError("No parsed resume with this id", code="RESUME_NOT_FOUND")
        return {"resume_id": resume_id, "candidate_id": texts[resume_id][0], "text": texts[resume_id][1]}
    monkeypatch.setattr(peers, "resume_text", resume_text)


async def resume_ids(qdrant) -> set[str]:
    points, _ = await qdrant.scroll("resumes", limit=100)
    return {p.payload["resume_id"] for p in points}


async def test_resume_chunks_and_only_the_newest_resume_stays(ready, qdrant, monkeypatch):
    candidate = str(uuid.uuid4())
    old, new = str(uuid7()), str(uuid7())  # UUIDv7: `new` was uploaded later
    fake_resume(monkeypatch, {old: (candidate, "Java developer " * 300), new: (candidate, "Python developer " * 300)})

    first = await indexing.index_resume(old)
    assert first["chunks"] > 1 and not first["superseded"]
    await indexing.index_resume(new)
    assert await resume_ids(qdrant) == {new}  # the older resume is gone
    late = await indexing.index_resume(old)  # the old upload's workflow arrives late
    assert late["superseded"] and await resume_ids(qdrant) == {new}
    count = (await qdrant.count("resumes")).count
    await indexing.index_resume(new)  # a repeated step
    assert (await qdrant.count("resumes")).count == count


async def test_similarity_is_higher_for_the_matching_resume(ready, monkeypatch):
    python_dev, java_dev = str(uuid.uuid4()), str(uuid.uuid4())
    r1, r2 = str(uuid7()), str(uuid7())
    fake_resume(monkeypatch, {r1: (python_dev, "Python FastAPI Postgres APIs developer"),
                              r2: (java_dev, "Java Spring mainframe COBOL")})
    await index_job(2)
    await indexing.index_resume(r1)
    await indexing.index_resume(r2)
    assert await search.similarity(JOB, python_dev) > await search.similarity(JOB, java_dev)
    with pytest.raises(NotFoundError, match="no indexed resume"):
        await search.similarity(JOB, str(uuid.uuid4()))
    with pytest.raises(NotFoundError, match="no vector"):
        await search.similarity(str(uuid.uuid4()), python_dev)

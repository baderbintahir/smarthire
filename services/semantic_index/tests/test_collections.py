"""Step 15.1: the collections from Appendix E.12, created at startup, repeat-safe, refusing a wrong size."""

import pytest
from qdrant_client import models

from app.repositories import vectors


async def test_collections_are_created_with_size_cosine_and_payload_indexes(qdrant):
    await vectors.ensure_collections(384)
    for name, indexed in (("jobs", {"job_id", "recruiter_id", "status"}), ("resumes", {"candidate_id"})):
        info = await qdrant.get_collection(name)
        assert info.config.params.vectors.size == 384
        assert info.config.params.vectors.distance == models.Distance.COSINE
        assert set(info.payload_schema) == indexed
        assert all(s.data_type == models.PayloadSchemaType.KEYWORD for s in info.payload_schema.values())


async def test_running_it_again_keeps_the_data(qdrant):
    await vectors.ensure_collections(384)
    await qdrant.upsert("jobs", [models.PointStruct(id=vectors.point_id("job", "j1", 1), vector=[0.1] * 384,
                                                    payload={"job_id": "j1"})])
    await vectors.ensure_collections(384)  # e.g. the service restarted
    assert (await qdrant.count("jobs")).count == 1


async def test_a_collection_built_for_another_model_stops_startup(qdrant):
    await vectors.ensure_collections(384)
    with pytest.raises(vectors.VectorSizeMismatch, match="size 384.*makes 768"):
        await vectors.ensure_collections(768, attempts=1)  # someone switched to a 768-dimension model


def test_point_ids_are_derived_so_a_repeat_overwrites():
    assert vectors.point_id("job", "j1", 1) == vectors.point_id("job", "j1", 1)  # retried activity -> same point
    assert vectors.point_id("job", "j1", 1) != vectors.point_id("job", "j1", 2)  # a new version -> a new point


def test_service_starts_and_reports_ready(make_client):
    with make_client() as client:
        assert client.get("/health/live").json() == {"status": "ok"}
        assert client.get("/health/ready").json() == {"status": "ok", "checks": {"qdrant": "ok", "redis": "ok"}}

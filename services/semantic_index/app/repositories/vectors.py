"""Qdrant, this service's own vector database (Step 15.1). Only this service talks to it (rule 1). All Qdrant
calls live here; the services above never build a Qdrant filter themselves.

Module-level client like the chassis' db.py / redis.py: init at startup, use anywhere.

The collections (Appendix E.12) are created at startup if missing, with their payload indexes. It is
repeat-safe: an existing collection is checked, never recreated or emptied. If an existing collection
has a DIFFERENT vector size, startup stops: vectors from two models can't be compared, and searching a
mix would silently return nonsense."""

import asyncio
import logging
import uuid
from dataclasses import dataclass

from qdrant_client import AsyncQdrantClient, models

log = logging.getLogger(__name__)

JOBS, RESUMES = "jobs", "resumes"
# Fixed namespace for point ids: the SAME inputs always give the SAME id (see point_id)
_NAMESPACE = uuid.UUID("6f1c3a52-9a54-4c5e-8f6e-2b0d7c1e4a90")


@dataclass(frozen=True)
class CollectionSpec:
    name: str
    indexed_fields: tuple[str, ...]  # payload fields searches FILTER on (Appendix E.12)


COLLECTIONS = (
    CollectionSpec(JOBS, ("job_id", "recruiter_id", "status")),
    CollectionSpec(RESUMES, ("candidate_id",)),
)


class VectorSizeMismatch(RuntimeError):
    """An existing collection was built for another embedding model."""


def point_id(*parts: object) -> str:
    """Qdrant ids must be integers or UUIDs. A UUID DERIVED from the parts (uuid5) means writing the same
    thing twice (a retried activity, a redelivered event) replaces one point instead of adding a duplicate:
    point_id("job", job_id, version)."""
    return str(uuid.uuid5(_NAMESPACE, ":".join(str(p) for p in parts)))


_client: AsyncQdrantClient | None = None


def init_qdrant(url: str, *, timeout: int = 5) -> AsyncQdrantClient:
    global _client
    _client = AsyncQdrantClient(url=url, timeout=timeout)  # REST over httpx (traced like any HTTP call)
    return _client


def get_client() -> AsyncQdrantClient:
    if _client is None:
        raise RuntimeError("Qdrant not initialised: call init_qdrant() at startup")
    return _client


async def close_qdrant() -> None:
    global _client
    if _client is not None:
        await _client.close()
    _client = None


async def qdrant_ping_check() -> None:
    await get_client().get_collections()


async def ensure_collections(vector_size: int, *, attempts: int = 15, delay: float = 2.0) -> None:
    """Create what's missing; check what exists. Retries while Qdrant is still starting (it starts at the
    same time as this service); a size mismatch is NOT retried: it needs a human."""
    for attempt in range(1, attempts + 1):
        try:
            for spec in COLLECTIONS:
                await _ensure(spec, vector_size)
            return
        except VectorSizeMismatch:
            raise
        except Exception as exc:
            if attempt == attempts:
                raise
            log.warning("Qdrant not ready (%s); retrying in %ss", exc, delay)
            await asyncio.sleep(delay)


async def _ensure(spec: CollectionSpec, vector_size: int) -> None:
    client = get_client()
    if not await client.collection_exists(spec.name):
        try:
            # COSINE: similarity = the angle between vectors (the meaning), not their length
            await client.create_collection(
                spec.name, vectors_config=models.VectorParams(size=vector_size, distance=models.Distance.COSINE))
            log.info("created Qdrant collection %s (size %d, cosine)", spec.name, vector_size)
        except Exception:
            if not await client.collection_exists(spec.name):  # a replica starting at the same moment won
                raise
    info = await client.get_collection(spec.name)
    size = info.config.params.vectors.size
    if size != vector_size:
        raise VectorSizeMismatch(
            f"collection {spec.name!r} holds vectors of size {size}, but the configured model makes {vector_size}: "
            "vectors from different models can't be compared. Re-index into a new collection (or, in dev only, "
            "delete it) before switching models")
    for field in spec.indexed_fields:
        if field not in (info.payload_schema or {}):
            # KEYWORD: exact-match filters on ids and statuses ("candidate_id = X"), fast and the basis of
            # data isolation (every retrieval filters on candidate_id or recruiter_id, E.12)
            await client.create_payload_index(spec.name, field_name=field, field_schema=models.PayloadSchemaType.KEYWORD)


# ---------- shared helpers ----------


def _match(**fields) -> list[models.FieldCondition]:
    return [models.FieldCondition(key=k, match=models.MatchValue(value=v)) for k, v in fields.items()]


def _where(*conditions: models.Condition) -> models.Filter:
    return models.Filter(must=list(conditions))


# ---------- jobs: one point per (job_id, version) ----------


async def upsert_job(job_id: str, version: int, vector: list[float], payload: dict) -> None:
    point = models.PointStruct(id=point_id("job", job_id, version), vector=vector,
                               payload={**payload, "job_id": job_id, "version": version})
    await get_client().upsert(JOBS, points=[point])  # same id twice = the same point overwritten


async def delete_job_version(job_id: str, version: int) -> None:
    await get_client().delete(JOBS, points_selector=models.PointIdsList(points=[point_id("job", job_id, version)]))


async def delete_job_versions_before(job_id: str, version: int) -> None:
    """Older versions are replaced by this one. "< version", never "!= version": an OLDER workflow finishing
    late must not delete a NEWER version's vector."""
    await get_client().delete(JOBS, points_selector=models.FilterSelector(filter=_where(
        *_match(job_id=job_id), models.FieldCondition(key="version", range=models.Range(lt=version)))))


async def set_job_status(job_id: str, status: str) -> None:
    await get_client().set_payload(JOBS, payload={"status": status}, points=_where(*_match(job_id=job_id)))


async def latest_job(job_id: str) -> models.Record | None:
    """The newest indexed version of a job, with its vector."""
    points, _ = await get_client().scroll(JOBS, scroll_filter=_where(*_match(job_id=job_id)), limit=50,
                                          with_vectors=True, with_payload=True)
    return max(points, key=lambda p: p.payload["version"], default=None)


# ---------- resumes: one point per chunk of a candidate's latest resume ----------


async def has_newer_resume(candidate_id: str, uploaded_ms: int) -> bool:
    points, _ = await get_client().scroll(RESUMES, scroll_filter=_where(
        *_match(candidate_id=candidate_id), models.FieldCondition(key="uploaded_ms", range=models.Range(gt=uploaded_ms))),
        limit=1)
    return bool(points)


async def replace_resume(candidate_id: str, resume_id: str, uploaded_ms: int,
                         pieces: list[tuple[str, list[float]]]) -> None:
    """Write this resume's chunks, then delete the candidate's OLDER resumes (only the active resume is
    searchable). Older = uploaded earlier, so two workflows finishing out of order can't remove the newer one."""
    points = [models.PointStruct(id=point_id("resume", resume_id, n), vector=vector,
                                 payload={"candidate_id": candidate_id, "resume_id": resume_id, "chunk_no": n,
                                          "uploaded_ms": uploaded_ms, "text": text})
              for n, (text, vector) in enumerate(pieces)]
    await get_client().upsert(RESUMES, points=points)
    await get_client().delete(RESUMES, points_selector=models.FilterSelector(filter=_where(
        *_match(candidate_id=candidate_id), models.FieldCondition(key="uploaded_ms", range=models.Range(lt=uploaded_ms)))))


async def best_chunk_score(vector: list[float], candidate_id: str) -> float | None:
    """Cosine similarity of the candidate's best-matching resume chunk (None: no indexed resume)."""
    result = await get_client().query_points(RESUMES, query=vector, query_filter=_where(*_match(candidate_id=candidate_id)),
                                             limit=1)
    return result.points[0].score if result.points else None


async def best_chunk_per_candidate(vector: list[float], candidate_ids: list[str], limit: int) -> list[models.ScoredPoint]:
    """Ranks candidates by their best chunk: one hit per candidate (grouped), only the given candidates."""
    groups = await get_client().query_points_groups(
        RESUMES, query=vector, group_by="candidate_id", limit=limit, group_size=1, with_payload=True,
        query_filter=_where(models.FieldCondition(key="candidate_id", match=models.MatchAny(any=candidate_ids))))
    return [group.hits[0] for group in groups.groups]


async def search(collection: str, vector: list[float], limit: int, **filters) -> list[models.ScoredPoint]:
    """Top-k by meaning, ALWAYS with the caller's filters (data isolation: E.12)."""
    if not filters:
        raise ValueError("a search without a filter is not allowed")
    result = await get_client().query_points(collection, query=vector, query_filter=_where(*_match(**filters)),
                                             limit=limit, with_payload=True)
    return result.points

"""Long-running assistant jobs (Step 16.6, E.11 `assistant_jobs`). AssistantRankingWorkflow's steps (our activities)
fill them batch by batch; every write is idempotent (keyed by the job id and the application id), so a
repeated workflow step changes nothing."""

from datetime import UTC, datetime

from pymongo.errors import DuplicateKeyError
from smarthire_common.mongo import get_db


def _jobs():
    return get_db()["assistant_jobs"]


async def create(job: dict) -> dict:
    """The commit step: insert once; a repeated step finds the same document."""
    try:
        await _jobs().insert_one({**job, "status": "RUNNING", "progress": {"done": 0, "total": len(job["params"]["applications"])},
                                  "entries": {}, "result": None, "created_at": datetime.now(UTC), "finished_at": None})
    except DuplicateKeyError:
        pass
    return await get(job["_id"])


async def get(job_id: str) -> dict | None:
    return await _jobs().find_one({"_id": job_id})


async def save_entries(job_id: str, entries: list[dict]) -> None:
    """One field per application ($set by key): writing a batch twice leaves the same document."""
    if entries:
        await _jobs().update_one({"_id": job_id}, {"$set": {f"entries.{e['application_id']}": e for e in entries}})
    doc = await get(job_id)
    await _jobs().update_one({"_id": job_id}, {"$set": {"progress.done": len(doc["entries"])}})


async def finish(job_id: str, status: str, result: dict | None) -> None:
    await _jobs().update_one({"_id": job_id, "status": "RUNNING"},
                             {"$set": {"status": status, "result": result, "finished_at": datetime.now(UTC)}})

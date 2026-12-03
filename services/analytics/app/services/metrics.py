"""The metrics API's numbers (Step 12.3; design v3.0: computed from the facts on each request), cached in
Redis for a few seconds.

Why cache: a dashboard refreshed by many recruiters would run the same queries over and over; the
numbers only need to be fresh to within seconds (events arrive asynchronously anyway)."""

import json
from datetime import UTC, datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import metrics as q

CACHE_KEY = "metrics:dashboard"  # E.13 metrics:{name}
WINDOW_DAYS = 30


def is_summary(intent: str) -> bool:
    """Part B counts "summaries generated" apart from other questions: intents that summarize."""
    return "summar" in intent.lower()


async def compute(session: AsyncSession, today=None) -> dict:
    since = (today or datetime.now(UTC).date()) - timedelta(days=WINDOW_DAYS - 1)
    holders = await q.role_holders(session)
    jobs_published, applications, applicants = await q.totals(session)
    failures = await q.failures_since(session, since)
    usage = await q.ai_usage_since(session, since)
    return {
        "total_candidates": holders.get("CANDIDATE", 0),  # role holders: someone with two roles counts in both
        "total_recruiters": holders.get("RECRUITER", 0),
        "total_jobs_published": jobs_published,
        "total_applications": applications,
        "applications_over_time": [{"day": d.isoformat(), "count": c} for d, c in await q.applications_since(session, since)],
        "application_to_interview_rate": await q.interview_rate(session),
        "average_days_to_hire": await q.average_days_to_hire(session),
        "most_applied_jobs": await q.most_applied_jobs(session),
        "average_applications_per_candidate": round(applications / applicants, 2) if applicants else None,
        "failures_last_30_days": {"total": sum(failures.values()), "by_source": failures},
        "ai_assistant_usage_last_30_days": {
            "recruiter_queries": sum(n for role, _, n in usage if role == "RECRUITER"),
            "candidate_queries": sum(n for role, _, n in usage if role == "CANDIDATE"),
            "summaries_generated": sum(n for _, intent, n in usage if is_summary(intent)),
            "by_intent": {intent: n for intent, n in _sum_by_intent(usage).items()},
        },
    }


def _sum_by_intent(usage: list[tuple[str, str, int]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for _, intent, n in usage:
        out[intent] = out.get(intent, 0) + n
    return out


async def cached(session: AsyncSession, redis: Redis, ttl_seconds: int) -> dict:
    if (hit := await redis.get(CACHE_KEY)) is not None:
        return json.loads(hit)
    result = await compute(session)
    await redis.set(CACHE_KEY, json.dumps(result), ex=ttl_seconds)
    return result

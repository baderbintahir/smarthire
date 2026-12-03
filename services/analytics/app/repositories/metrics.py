"""Every metric, computed from the facts when asked (design v3.0, Review 2). Plain SQL: each query says in
one place exactly what a number means. The per-day series read the continuous aggregates (migration 0005);
the rest scan `facts` by kind (ix_facts_kind_occurred_at), small for the whole platform's history.

The assignment's list (Part A section 5, Part B "Analytics Metrics") and where each comes from:
    Total Candidates / Recruiters      role holders now: each user's LAST register/grant/revoke per role
    Total Jobs Published               jobs with at least one JobReady (re-publishing doesn't count again)
    New Applications Over Time         applications_daily (continuous aggregate)
    Application-to-Interview Rate      applications that ever reached a stage named "...interview..."
    Average Time to Hire               HIRED decision time - submission time, in days
    Most Applied Jobs                  ApplicationSubmitted per job, titled by its latest JobReady
    Average Applications per Candidate applications / distinct candidates
    Failed Workflows / System Errors   failures_daily (continuous aggregate): scoring, notifications, indexing,
                                       parsing, publishing, dead-lettered events
    AI Assistant Usage                 ai_usage_daily (continuous aggregate): recruiter / candidate questions,
                                       summaries (intents that summarize)"""

from datetime import date

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

ROLE_HOLDERS = text("""
    WITH changes AS (
        -- a registration gives every role in `roles` (v1 events: only `role`)
        SELECT f.data->>'user_id' AS user_id, r.role, true AS held, f.occurred_at
        FROM facts f, jsonb_array_elements_text(COALESCE(f.data->'roles', jsonb_build_array(f.data->'role'))) AS r(role)
        WHERE f.kind = 'UserRegistered'
        UNION ALL
        SELECT data->>'user_id', data->>'role', kind = 'RoleGranted', occurred_at
        FROM facts WHERE kind IN ('RoleGranted', 'RoleRevoked')
    ), latest AS (
        SELECT DISTINCT ON (user_id, role) role, held FROM changes ORDER BY user_id, role, occurred_at DESC
    )
    SELECT role, count(*) FROM latest WHERE held GROUP BY role""")

TOTALS = text("""
    SELECT count(DISTINCT data->>'job_id') FILTER (WHERE kind = 'JobReady'),
           count(*) FILTER (WHERE kind = 'ApplicationSubmitted'),
           count(DISTINCT data->>'candidate_id') FILTER (WHERE kind = 'ApplicationSubmitted')
    FROM facts WHERE kind IN ('JobReady', 'ApplicationSubmitted')""")

INTERVIEW_RATE = text("""
    SELECT count(*) AS submitted,
           count(*) FILTER (WHERE EXISTS (
               SELECT 1 FROM facts s WHERE s.kind = 'ApplicationStageChanged'
                 AND s.data->>'application_id' = a.data->>'application_id' AND s.data->>'to_stage' ILIKE '%interview%'))
    FROM facts a WHERE a.kind = 'ApplicationSubmitted'""")

DAYS_TO_HIRE = text("""
    SELECT avg(EXTRACT(EPOCH FROM h.occurred_at - a.occurred_at)) / 86400
    FROM facts h JOIN facts a ON a.kind = 'ApplicationSubmitted' AND a.data->>'application_id' = h.data->>'application_id'
    WHERE h.kind = 'ApplicationDecisionMade' AND h.data->>'decision' = 'HIRED'""")

MOST_APPLIED = text("""
    WITH titles AS (  -- the title of each job's newest published version
        SELECT DISTINCT ON (data->>'job_id') data->>'job_id' AS job_id, data->>'title' AS title
        FROM facts WHERE kind = 'JobReady' ORDER BY data->>'job_id', (data->>'version')::int DESC, occurred_at DESC
    )
    SELECT a.data->>'job_id' AS job_id, COALESCE(t.title, max(a.data->>'job_title'), '') AS title, count(*) AS applications
    FROM facts a LEFT JOIN titles t ON t.job_id = a.data->>'job_id'
    WHERE a.kind = 'ApplicationSubmitted'
    GROUP BY a.data->>'job_id', t.title ORDER BY applications DESC, job_id LIMIT :limit""")

APPLICATIONS_DAILY = text("SELECT day::date, count FROM applications_daily WHERE day >= :since ORDER BY day")
FAILURES = text("SELECT source, sum(count)::int FROM failures_daily WHERE day >= :since GROUP BY source")
AI_USAGE = text("SELECT role, intent, sum(count)::int FROM ai_usage_daily WHERE day >= :since GROUP BY role, intent")


async def role_holders(session: AsyncSession) -> dict[str, int]:
    return {role: n for role, n in (await session.execute(ROLE_HOLDERS)).all()}


async def totals(session: AsyncSession) -> tuple[int, int, int]:
    """(jobs published, applications, distinct applicants)"""
    return tuple((await session.execute(TOTALS)).one())


async def interview_rate(session: AsyncSession) -> float | None:
    submitted, interviewed = (await session.execute(INTERVIEW_RATE)).one()
    return round(interviewed / submitted, 4) if submitted else None


async def average_days_to_hire(session: AsyncSession) -> float | None:
    days = (await session.execute(DAYS_TO_HIRE)).scalar_one()
    return round(float(days), 2) if days is not None else None


async def most_applied_jobs(session: AsyncSession, limit: int = 5) -> list[dict]:
    return [{"job_id": job_id, "title": title, "applications": n}
            for job_id, title, n in (await session.execute(MOST_APPLIED, {"limit": limit})).all()]


async def applications_since(session: AsyncSession, since: date) -> list[tuple[date, int]]:
    return list((await session.execute(APPLICATIONS_DAILY, {"since": since})).all())


async def failures_since(session: AsyncSession, since: date) -> dict[str, int]:
    return {source: n for source, n in (await session.execute(FAILURES, {"since": since})).all()}


async def ai_usage_since(session: AsyncSession, since: date) -> list[tuple[str, str, int]]:
    return list((await session.execute(AI_USAGE, {"since": since})).all())

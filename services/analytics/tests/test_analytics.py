"""Design v3.0 (Review 2): Kafka events -> facts (a TimescaleDB hypertable) -> every metric computed from the
facts, on real TimescaleDB. Each event goes through facts.record, exactly as the Kafka consumer calls it."""

import uuid
from datetime import UTC, date, datetime, timedelta

import pytest
from alembic import command
from smarthire_common import db
from smarthire_common.events import EventEnvelope

from app.events.handlers import HANDLERS, TOPICS
from app.services import facts as facts_service
from app.services import metrics

TODAY = date(2026, 11, 3)


def event(kind: str, data: dict, at: datetime | None = None) -> EventEnvelope:
    """An event as it arrives from Kafka; its id is fixed here, so feeding it twice tests the duplicate guard."""
    return EventEnvelope(event_type=kind, producer="test", payload=data, occurred_at=at or datetime(2026, 11, 3, 10, tzinfo=UTC))


async def feed(*events):
    for e in events:
        async with db.session_scope() as s:
            await facts_service.record(s, e)


async def numbers() -> dict:
    async with db.session_scope() as s:
        return await metrics.compute(s, today=TODAY)


def job_ready(job_id, title="Backend Engineer", version=3):
    return event("JobReady", {"job_id": job_id, "recruiter_id": str(uuid.uuid4()), "title": title, "status": "READY",
                              "stages": ["Interview"], "eligibility_rules": {}, "application_limit": None,
                              "deadline": None, "version": version})


def submitted(app_id, job_id, candidate_id, at=None, title="Backend Engineer"):
    return event("ApplicationSubmitted", {"application_id": app_id, "job_id": job_id, "candidate_id": candidate_id,
                                          "recruiter_id": str(uuid.uuid4()), "job_title": title}, at)


def stage(app_id, to_stage, at):
    return event("ApplicationStageChanged", {"application_id": app_id, "job_id": str(uuid.uuid4()),
                                             "candidate_id": str(uuid.uuid4()), "from_stage": "SCREENING",
                                             "to_stage": to_stage}, at)


def decided(app_id, decision, at):
    return event("ApplicationDecisionMade", {"application_id": app_id, "job_id": str(uuid.uuid4()),
                                             "candidate_id": str(uuid.uuid4()), "decision": decision}, at)


# ---------------------------------------------------------------- schema


def test_upgrade_downgrade_upgrade(migrated):
    command.downgrade(migrated, "base")
    command.upgrade(migrated, "head")


def test_models_match_migrations(migrated):
    command.check(migrated)


# ---------------------------------------------------------------- the metrics, end to end through is_new_fact_recorded


async def test_all_metrics_from_a_small_story(database):
    job_a, job_b = str(uuid.uuid4()), str(uuid.uuid4())
    jane, john = str(uuid.uuid4()), str(uuid.uuid4())
    apps = [str(uuid.uuid4()) for _ in range(3)]
    day1, day2 = datetime(2026, 11, 1, 9, tzinfo=UTC), datetime(2026, 11, 2, 9, tzinfo=UTC)
    await feed(
        event("UserRegistered", {"user_id": jane, "role": "CANDIDATE"}),
        event("UserRegistered", {"user_id": john, "role": "CANDIDATE"}),
        event("UserRegistered", {"user_id": str(uuid.uuid4()), "role": "RECRUITER"}),
        event("UserRegistered", {"user_id": str(uuid.uuid4()), "role": "ADMIN"}),  # not counted
        job_ready(job_a, "Backend Engineer"), job_ready(job_a, "Senior Backend Engineer", version=5),  # re-published
        job_ready(job_b, "Data Engineer"),
        submitted(apps[0], job_a, jane, day1), submitted(apps[1], job_b, jane, day2), submitted(apps[2], job_a, john, day2),
        stage(apps[0], "Technical Interview", day1 + timedelta(days=1)),
        stage(apps[0], "Final interview", day1 + timedelta(days=3)),  # only the FIRST interview counts
        decided(apps[0], "HIRED", day1 + timedelta(days=4)),
        decided(apps[1], "REJECTED", day2 + timedelta(days=1)),
        event("JobPublishFailed", {"job_id": job_b, "recruiter_id": str(uuid.uuid4()), "version": 2, "reason": "x"}),
        event("SystemFailure", {"source": "candidate", "kind": "DEAD_LETTER"}),
        # Design v3.0: failures the assignment lists that weren't counted before (notifications, indexing)
        event("SystemFailure", {"source": "notification", "kind": "WORKFLOW_FAILED", "detail": "email x"}),
        event("SystemFailure", {"source": "semantic_index", "kind": "WORKFLOW_FAILED", "detail": "resume y"}),
    )
    m = await numbers()
    assert (m["total_candidates"], m["total_recruiters"], m["total_jobs_published"]) == (2, 1, 2)  # first versions only
    assert m["applications_over_time"] == [{"day": "2026-11-01", "count": 1}, {"day": "2026-11-02", "count": 2}]
    assert m["application_to_interview_rate"] == round(1 / 3, 4)
    assert m["average_days_to_hire"] == 4.0
    assert m["most_applied_jobs"][0] == {"job_id": job_a, "title": "Senior Backend Engineer", "applications": 2}
    assert m["average_applications_per_candidate"] == 1.5
    assert m["total_applications"] == 3
    assert m["failures_last_30_days"] == {"total": 4, "by_source": {"candidate": 1, "job_publishing_workflow": 1,
                                                                    "notification": 1, "semantic_index": 1}}


async def test_replayed_events_change_nothing(database):
    events = [event("UserRegistered", {"user_id": str(uuid.uuid4()), "role": "CANDIDATE"}),
              submitted(str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4()))]
    await feed(*events)
    before = await numbers()
    await feed(*events)  # delivered again (Kafka is at-least-once)
    assert await numbers() == before


async def test_totals_count_role_holders_through_grant_revoke_and_replay(database):
    """Design v1.1: a person holding two roles is counted in both totals; grants add, revokes remove;
    v1 events (single role, replayed by a rebuild) still count; replaying everything changes nothing."""
    rita, ana, old = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    story = [
        event("UserRegistered", {"user_id": rita, "role": "RECRUITER", "roles": ["RECRUITER", "CANDIDATE"]}),
        event("UserRegistered", {"user_id": ana, "role": "CANDIDATE", "roles": ["CANDIDATE"]}),
        event("UserRegistered", {"user_id": old, "role": "RECRUITER"}),  # v1 event, before roles existed
        event("RoleGranted", {"user_id": ana, "role": "RECRUITER", "granted_by": None}),
        event("RoleGranted", {"user_id": ana, "role": "ADMIN", "granted_by": rita}),  # admins aren't counted
        event("RoleRevoked", {"user_id": rita, "role": "CANDIDATE", "revoked_by": rita}),
    ]
    for minute, e in enumerate(story):  # each change after the previous one: the LAST change per role decides
        e.occurred_at = datetime(2026, 11, 3, 10, minute, tzinfo=UTC)
    await feed(*story)
    m = await numbers()
    assert (m["total_candidates"], m["total_recruiters"]) == (1, 3)  # ana | rita, old, ana
    await feed(*story)  # delivered again: the event ids skip every one
    assert await numbers() == m


async def test_revoking_a_role_never_counted_stays_at_zero(database):
    # A user from before events existed: their registration was never counted
    await feed(event("RoleRevoked", {"user_id": str(uuid.uuid4()), "role": "RECRUITER", "revoked_by": str(uuid.uuid4())}))
    assert (await numbers())["total_recruiters"] == 0


async def test_application_before_its_job_ready_still_counts_once(database):
    """Different topics have no order between them: JobReady may be stored after an application."""
    job_id = str(uuid.uuid4())
    await feed(submitted(str(uuid.uuid4()), job_id, str(uuid.uuid4()), title=""), job_ready(job_id, "Late Title"))
    m = await numbers()
    assert m["total_jobs_published"] == 1 and m["most_applied_jobs"] == [{"job_id": job_id, "title": "Late Title",
                                                                          "applications": 1}]


async def test_empty_read_model_has_no_ratios(database):
    m = await numbers()
    assert m["application_to_interview_rate"] is None and m["average_days_to_hire"] is None
    assert m["average_applications_per_candidate"] is None and m["total_candidates"] == 0


async def test_ai_assistant_usage_from_the_assignment(database):
    """Part B: "Count of recruiter queries, candidate queries, summaries generated"."""
    def asked(role, intent):
        return event("AssistantQueryCompleted", {"user_id": str(uuid.uuid4()), "role": role, "intent": intent,
                                                 "tokens_in": 10, "tokens_out": 20, "latency_ms": 900})
    await feed(asked("RECRUITER", "shortlist"), asked("RECRUITER", "summarize_resume"), asked("CANDIDATE", "fit_check"))
    usage = (await numbers())["ai_assistant_usage_last_30_days"]
    assert (usage["recruiter_queries"], usage["candidate_queries"], usage["summaries_generated"]) == (2, 1, 1)
    assert usage["by_intent"] == {"shortlist": 1, "summarize_resume": 1, "fit_check": 1}


def test_the_consumer_handles_every_fact_event_on_its_topics():
    from smarthire_common.event_catalog import EVENT_TOPICS

    assert set(HANDLERS) == set(facts_service.FACT_FIELDS)
    assert {EVENT_TOPICS[kind] for kind in HANDLERS} == set(TOPICS)


# ---------------------------------------------------------------- the API


def test_metrics_api_is_for_recruiters_and_admins_and_cached(client, tokens, redis_url):
    from smarthire_common import testing

    assert client.get("/analytics/metrics", headers=tokens.headers(role="CANDIDATE")).status_code == 403
    assert client.get("/analytics/metrics").status_code == 401
    body = client.get("/analytics/metrics", headers=tokens.headers(role="RECRUITER")).json()
    assert body["total_candidates"] == 0

    async def cache_ttl():
        from redis.asyncio import Redis

        redis = Redis.from_url(redis_url)
        ttl = await redis.ttl(metrics.CACHE_KEY)
        await redis.aclose()
        return ttl

    assert 0 < testing.run(cache_ttl()) <= 10  # cached for a few seconds
    assert client.get("/analytics/metrics", headers=tokens.headers(role="ADMIN")).json() == body


# ---------------------------------------------------------------- facts


async def test_an_event_delivered_twice_is_stored_once(database):
    e = event("UserRegistered", {"user_id": str(uuid.uuid4()), "role": "CANDIDATE", "roles": ["CANDIDATE"]})
    async with db.session_scope() as s:
        assert await facts_service.record(s, e) is True
    async with db.session_scope() as s:
        assert await facts_service.record(s, e) is False
    assert (await numbers())["total_candidates"] == 1


async def test_facts_keep_only_what_the_metrics_need(database):
    from sqlalchemy import text

    e = job_ready(str(uuid.uuid4()), "SRE", 1)
    e.payload["description"] = "long text"
    await feed(e)
    async with db.session_scope() as s:
        data = (await s.execute(text("SELECT data FROM facts WHERE fact_id = :id"), {"id": str(e.event_id)})).scalar_one()
    assert set(data) == {"job_id", "title", "version"}


async def test_facts_is_a_hypertable_with_three_continuous_aggregates(database):
    from sqlalchemy import text

    async with db.session_scope() as s:
        hypertables = (await s.execute(text("SELECT hypertable_name FROM timescaledb_information.hypertables"
                                            " WHERE hypertable_schema = 'analytics'"))).scalars().all()
        views = (await s.execute(text("SELECT view_name FROM timescaledb_information.continuous_aggregates"
                                      " WHERE view_schema = 'analytics' ORDER BY view_name"))).scalars().all()
    assert hypertables == ["facts"]
    assert views == ["ai_usage_daily", "applications_daily", "failures_daily"]

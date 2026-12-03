"""Events -> facts (design v3.0, Review 2). Analytics' Kafka consumer hands every event to `record`, in the
consumer's transaction (with the processed_events row the chassis writes): stored once, never counted twice.

A fact keeps only what the metrics read: ids, a title, a stage, a decision. No names, no emails, no
descriptions (E.1 principle 10), and small rows. Times are the EVENT's (occurred_at), never now(): a fact
re-read from Kafka a month later lands on the same day as the first time."""

from smarthire_common.events import EventEnvelope
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import facts as facts_repo

# What a fact keeps, per event type (the consumer ignores event types not listed here)
FACT_FIELDS = {
    "UserRegistered": ("user_id", "role", "roles"),
    "RoleGranted": ("user_id", "role"),
    "RoleRevoked": ("user_id", "role"),
    "JobReady": ("job_id", "title", "version"),
    "JobPublishFailed": ("job_id", "version"),
    "ApplicationSubmitted": ("application_id", "job_id", "candidate_id", "job_title"),
    "ApplicationStageChanged": ("application_id", "to_stage"),
    "ApplicationDecisionMade": ("application_id", "decision"),
    "CandidateScored": ("application_id",),
    "SystemFailure": ("source", "kind"),
    "AssistantQueryCompleted": ("role", "intent"),
}


def keep_metric_fields(kind: str, data: dict) -> dict:
    return {k: data[k] for k in FACT_FIELDS[kind] if k in data}


async def record(session: AsyncSession, event: EventEnvelope) -> bool:
    """The consumer's handler for every fact event. True = new, False = already stored (a redelivery that
    slipped past processed_events, e.g. the same event re-read after a consumer group reset)."""
    return await facts_repo.is_fact_inserted(session, fact_id=str(event.event_id), kind=event.event_type,
                                             occurred_at=event.occurred_at,
                                             data=keep_metric_fields(event.event_type, event.payload))

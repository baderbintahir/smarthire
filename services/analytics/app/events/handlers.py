"""Analytics' Kafka consumer (design v3.0, Review 2): every fact event becomes a row in `facts`.

Consumer group `analytics` on the fact topics. The chassis EventConsumer runs each handler in ONE transaction
with the processed_events insert, and commits the Kafka offset only after that transaction: an event is
stored exactly once even though Kafka delivers at least once."""

from app.services import facts

TOPICS = ["identity.users", "jobs.lifecycle", "applications.lifecycle", "scoring.results", "system.failures",
          "assistant.usage"]


async def _record(session, event) -> None:
    await facts.record(session, event)


# Every event type Analytics counts; other types on these topics are skipped by the chassis ("ignored")
HANDLERS = {event_type: _record for event_type in facts.FACT_FIELDS}

"""Appendix E.9 (design v3.0, Review 2): Analytics keeps ONLY facts. Every event it consumes from Kafka is
stored once, as a row here, and every metric is computed from these rows when asked (app/repositories/
metrics.py). No hand-kept counters: a number can't drift from the facts it is made of.

`facts` is a TimescaleDB HYPERTABLE: Postgres sees one table, TimescaleDB stores it in chunks by
occurred_at (30 days each), so "the last 30 days" only reads the newest chunks. The per-day series are
CONTINUOUS AGGREGATES over it (migration 0005): materialized views TimescaleDB keeps up to date by itself."""

from datetime import datetime
from enum import StrEnum

from sqlalchemy import DateTime, Index, Text, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from smarthire_common.kafka import ProcessedEventMixin
from smarthire_common.models import Base, pg_enum


class FactKind(StrEnum):
    """A native PostgreSQL ENUM, fact_kind (design v2.2): the event types Analytics consumes.
    A new kind = ALTER TYPE fact_kind ADD VALUE."""

    USER_REGISTERED = "UserRegistered"
    ROLE_GRANTED = "RoleGranted"
    ROLE_REVOKED = "RoleRevoked"
    JOB_READY = "JobReady"
    JOB_PUBLISH_FAILED = "JobPublishFailed"
    APPLICATION_SUBMITTED = "ApplicationSubmitted"
    APPLICATION_STAGE_CHANGED = "ApplicationStageChanged"
    APPLICATION_DECISION_MADE = "ApplicationDecisionMade"
    CANDIDATE_SCORED = "CandidateScored"
    SYSTEM_FAILURE = "SystemFailure"
    ASSISTANT_QUERY_COMPLETED = "AssistantQueryCompleted"


class Fact(Base):
    __tablename__ = "facts"
    __table_args__ = (
        Index("ix_facts_occurred_at", "occurred_at"),  # time range scans (TimescaleDB's own index is off)
        Index("ix_facts_kind_occurred_at", "kind", "occurred_at"),  # every metric filters by kind
    )

    # The Kafka event id (facts from design v2.x: the workflow run + kind). A hypertable's unique keys must
    # include its time column, hence the pair
    fact_id: Mapped[str] = mapped_column(Text, primary_key=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)  # when it happened
    kind: Mapped[FactKind] = mapped_column(pg_enum(FactKind, "fact_kind"))
    data: Mapped[dict] = mapped_column(JSONB)  # only the fields the metrics need: ids, a title, a stage name
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ProcessedEvent(ProcessedEventMixin, Base):
    """Kafka delivers at least once: an event id already here was handled before (Appendix E.10)."""

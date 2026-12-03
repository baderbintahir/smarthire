"""Appendix E.8 (design v3.0, Review 2). notification_key UNIQUE makes every notification idempotent at the
database level: the same event can't queue the same email, or show the same in-app notification, twice,
however often Kafka delivers it. Templates are files (app/templates/), no longer a table."""

import uuid
from datetime import datetime
from enum import StrEnum

from sqlalchemy import CheckConstraint, DateTime, Index, Text, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from smarthire_common.kafka import ProcessedEventMixin
from smarthire_common.models import Base, new_id, pg_enum
from smarthire_common.outbox import OutboxMixin


class EmailStatus(StrEnum):
    """A native PostgreSQL ENUM, email_status (design v2.2)."""

    QUEUED = "QUEUED"
    SENT = "SENT"
    FAILED = "FAILED"


class NotificationLog(Base):
    """One email: QUEUED by the consumer, sent (and retried) by the background sender."""

    __tablename__ = "notification_log"
    __table_args__ = (
        CheckConstraint("attempts >= 0", name="attempts_non_negative"),
        # Finding emails by status and age: stuck QUEUED or FAILED ones (operators), old SENT ones (retention)
        Index("ix_notification_log_status_created", "status", "created_at"),
        # The sender's query: QUEUED emails whose next try is due (only those rows are in the index)
        Index("ix_notification_log_due", "next_attempt_at", postgresql_where=text("status = 'QUEUED'")),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=new_id)
    notification_key: Mapped[str] = mapped_column(Text, unique=True)  # "<event_id>:<template code>"
    recipient: Mapped[str] = mapped_column(Text)  # the email address, looked up when queued
    template_code: Mapped[str] = mapped_column(Text)  # a file in app/templates/
    payload: Mapped[dict] = mapped_column(JSONB)  # the template's variables
    status: Mapped[EmailStatus] = mapped_column(pg_enum(EmailStatus, "email_status"), server_default=text("'QUEUED'"))
    attempts: Mapped[int] = mapped_column(server_default=text("0"))
    last_error: Mapped[str | None] = mapped_column(Text)
    next_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())  # backoff
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class InAppNotification(Base):
    """What the user sees in the app (Review 2): stored per event, read with GET /notifications, pushed live
    over GET /notifications/stream. Written in the same transaction as the email row."""

    __tablename__ = "in_app_notifications"
    __table_args__ = (
        # "My notifications, newest first" (keyset pages on created_at, id)
        Index("ix_in_app_notifications_user_created", "user_id", text("created_at DESC"), text("id DESC")),
        # "How many unread?" counts only unread rows (the index holds nothing else)
        Index("ix_in_app_notifications_unread", "user_id", postgresql_where=text("read_at IS NULL")),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=new_id)
    notification_key: Mapped[str] = mapped_column(Text, unique=True)  # "<event_id>:<template code>"
    user_id: Mapped[uuid.UUID]
    template_code: Mapped[str] = mapped_column(Text)
    title: Mapped[str] = mapped_column(Text)  # the rendered subject
    body: Mapped[str] = mapped_column(Text)  # the rendered body
    link: Mapped[dict] = mapped_column(JSONB, server_default=text("'{}'"))  # application_id / job_id to open
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ProcessedEvent(ProcessedEventMixin, Base):
    """Kafka delivers at least once: an event id already here was handled before (Appendix E.10)."""


class OutboxEvent(OutboxMixin, Base):
    """SystemFailure when an email can never be sent (Analytics counts it)."""

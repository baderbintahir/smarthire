"""All SQL for emails (notification_log) and in-app notifications."""

import uuid
from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import EmailStatus, InAppNotification, NotificationLog


# ---------------------------------------------------------------- emails


async def queue(session: AsyncSession, *, key: str, recipient: str, template_code: str, payload: dict) -> uuid.UUID | None:
    """Insert a QUEUED email unless this key exists. The id when new, None for a duplicate."""
    stmt = (insert(NotificationLog)
            .values(id=uuid.uuid4(), notification_key=key, recipient=recipient, template_code=template_code, payload=payload)
            .on_conflict_do_nothing(index_elements=[NotificationLog.notification_key])
            .returning(NotificationLog.id))
    return (await session.execute(stmt)).scalar_one_or_none()


async def due_ids(session: AsyncSession, limit: int) -> list[uuid.UUID]:
    """QUEUED emails whose next try is due (ix_notification_log_due), oldest first."""
    stmt = (select(NotificationLog.id).where(NotificationLog.status == EmailStatus.QUEUED,
                                             NotificationLog.next_attempt_at <= func.now())
            .order_by(NotificationLog.next_attempt_at).limit(limit))
    return list((await session.execute(stmt)).scalars())


async def queued_stats(session: AsyncSession) -> tuple[int, float]:
    """How many emails wait (QUEUED) and the age in seconds of the oldest one (0 when none): the sender's backlog."""
    stmt = select(func.count(), func.coalesce(func.extract("epoch", func.now() - func.min(NotificationLog.created_at)), 0)
                  ).where(NotificationLog.status == EmailStatus.QUEUED)
    count, oldest = (await session.execute(stmt)).one()
    return count, float(oldest)


async def lock_for_sending(session: AsyncSession, notification_id: uuid.UUID) -> NotificationLog | None:
    """Lock the row until commit. SKIP LOCKED: if another sender has this email right now, None."""
    stmt = select(NotificationLog).where(NotificationLog.id == notification_id).with_for_update(skip_locked=True)
    return (await session.execute(stmt)).scalar_one_or_none()


async def mark_sent(session: AsyncSession, notification_id: uuid.UUID) -> None:
    await session.execute(update(NotificationLog).where(NotificationLog.id == notification_id)
                          .values(status=EmailStatus.SENT, sent_at=func.now(), attempts=NotificationLog.attempts + 1, last_error=None))


async def record_failure(session: AsyncSession, notification_id: uuid.UUID, error: str, *, retry_at: datetime | None) -> None:
    """One failed attempt: retry at `retry_at`, or (None) give up: FAILED."""
    values = {"attempts": NotificationLog.attempts + 1, "last_error": error[:1000]}
    values |= {"next_attempt_at": retry_at} if retry_at else {"status": EmailStatus.FAILED}
    await session.execute(update(NotificationLog).where(NotificationLog.id == notification_id).values(**values))


async def find_by_key(session: AsyncSession, key: str) -> NotificationLog | None:
    return (await session.execute(select(NotificationLog).where(NotificationLog.notification_key == key))).scalar_one_or_none()


# ---------------------------------------------------------------- in-app


async def add_in_app(session: AsyncSession, *, key: str, user_id: uuid.UUID, template_code: str, title: str, body: str,
                     link: dict) -> InAppNotification | None:
    """Insert unless this key exists. The new row, or None for a duplicate."""
    stmt = (insert(InAppNotification)
            .values(id=uuid.uuid4(), notification_key=key, user_id=user_id, template_code=template_code, title=title,
                    body=body, link=link)
            .on_conflict_do_nothing(index_elements=[InAppNotification.notification_key])
            .returning(InAppNotification))
    return (await session.execute(stmt)).scalar_one_or_none()


async def list_own(session: AsyncSession, user_id: uuid.UUID, *, unread_only: bool, limit: int,
                   before: tuple[datetime, uuid.UUID] | None) -> list[InAppNotification]:
    stmt = select(InAppNotification).where(InAppNotification.user_id == user_id)
    if unread_only:
        stmt = stmt.where(InAppNotification.read_at.is_(None))
    if before is not None:  # keyset page: strictly older than the last item seen
        stmt = stmt.where((InAppNotification.created_at, InAppNotification.id) < before)
    stmt = stmt.order_by(InAppNotification.created_at.desc(), InAppNotification.id.desc()).limit(limit)
    return list((await session.execute(stmt)).scalars())


async def unread_count(session: AsyncSession, user_id: uuid.UUID) -> int:
    stmt = select(func.count()).where(InAppNotification.user_id == user_id, InAppNotification.read_at.is_(None))
    return (await session.execute(stmt)).scalar_one()


async def mark_read(session: AsyncSession, user_id: uuid.UUID, notification_id: uuid.UUID | None = None) -> int:
    """One (owned) notification, or all of the user's. Already read stays as it was. Returns rows changed."""
    stmt = update(InAppNotification).where(InAppNotification.user_id == user_id, InAppNotification.read_at.is_(None))
    if notification_id is not None:
        stmt = stmt.where(InAppNotification.id == notification_id)
    return (await session.execute(stmt.values(read_at=func.now()))).rowcount


async def get_own(session: AsyncSession, user_id: uuid.UUID, notification_id: uuid.UUID) -> InAppNotification | None:
    row = await session.get(InAppNotification, notification_id)
    return row if row is not None and row.user_id == user_id else None

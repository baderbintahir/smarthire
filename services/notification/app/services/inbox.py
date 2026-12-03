"""In-app notifications (design v3.0, Review 2): stored per event, listed and marked read by their owner,
and PUSHED live: after the consumer's transaction commits, the new notification is published on the Redis
channel notifications:{user_id}; every open GET /notifications/stream for that user (on any replica)
receives it. Redis pub/sub keeps nothing: a client that was offline reads the list instead."""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator

from smarthire_common.errors import NotFoundError
from smarthire_common.redis import get_redis
from sqlalchemy import event as orm_event
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import InAppNotification
from app.repositories import notifications as repo

HEARTBEAT_SECONDS = 15  # an SSE comment line now and then keeps proxies from closing an idle stream


def channel(user_id) -> str:
    return f"notifications:{user_id}"


def view(n: InAppNotification) -> dict:
    return {"id": str(n.id), "kind": n.template_code, "title": n.title, "body": n.body, "link": n.link,
            "created_at": n.created_at.isoformat(), "read_at": n.read_at.isoformat() if n.read_at else None}


def publish_after_commit(session: AsyncSession, notification: InAppNotification) -> None:
    """Push only once the row is really stored: a rolled-back notification is never shown."""
    message = json.dumps(view(notification))
    user_id = notification.user_id

    def after_commit(_session) -> None:
        async def push() -> None:
            await get_redis().publish(channel(user_id), message)
        asyncio.get_running_loop().create_task(push())

    orm_event.listen(session.sync_session, "after_commit", after_commit, once=True)


async def page(session: AsyncSession, user_id: uuid.UUID, *, unread_only: bool, limit: int, cursor: str | None) -> dict:
    before = None
    if cursor:
        created_at, last_id = cursor.split("|")
        from datetime import datetime
        before = (datetime.fromisoformat(created_at), uuid.UUID(last_id))
    rows = await repo.list_own(session, user_id, unread_only=unread_only, limit=limit + 1, before=before)
    items, more = rows[:limit], len(rows) > limit
    return {"items": [view(n) for n in items], "unread_count": await repo.unread_count(session, user_id),
            "next_cursor": f"{items[-1].created_at.isoformat()}|{items[-1].id}" if more else None}


async def mark_read(session: AsyncSession, user_id: uuid.UUID, notification_id: uuid.UUID) -> dict:
    if await repo.get_own(session, user_id, notification_id) is None:
        raise NotFoundError("Notification not found", code="NOTIFICATION_NOT_FOUND")  # someone else's: 404 too
    await repo.mark_read(session, user_id, notification_id)
    await session.commit()
    session.expire_all()
    return view(await repo.get_own(session, user_id, notification_id))


async def mark_all_read(session: AsyncSession, user_id: uuid.UUID) -> dict:
    changed = await repo.mark_read(session, user_id)
    await session.commit()
    return {"marked_read": changed}


async def stream(user_id: uuid.UUID, unread: int) -> AsyncIterator[str]:
    """Server-Sent Events: first the unread count, then each new notification as it arrives."""
    pubsub = get_redis().pubsub()
    await pubsub.subscribe(channel(user_id))
    try:
        yield f"event: unread\ndata: {json.dumps({'unread_count': unread})}\n\n"
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=HEARTBEAT_SECONDS)
            if message is None:
                yield ": keep-alive\n\n"
                continue
            data = message["data"].decode() if isinstance(message["data"], bytes) else message["data"]
            yield f"event: notification\ndata: {data}\n\n"
    finally:
        await pubsub.unsubscribe(channel(user_id))
        await pubsub.aclose()

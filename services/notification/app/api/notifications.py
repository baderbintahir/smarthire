"""In-app notifications (design v3.0, Review 2). Gateway: /api/notifications/* -> /notifications/*.
Every route is the caller's own data: the user id comes from the token, never from the request.

    GET  /notifications?unread_only=&limit=&cursor=   newest first, with the unread count
    GET  /notifications/unread-count
    POST /notifications/{id}/read                      404 if it isn't yours
    POST /notifications/read-all
    GET  /notifications/stream                         SSE: the unread count, then new ones live
    GET  /notifications/templates                      ADMIN: the email/in-app templates (app/templates/)"""

import uuid

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse
from smarthire_common.auth import CurrentUser, get_current_user, require_role
from smarthire_common.db import get_session
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import notifications as repo
from app.services import inbox, templates

router = APIRouter(prefix="/notifications", tags=["notifications"])


@router.get("")
async def my_notifications(unread_only: bool = False, limit: int = Query(20, ge=1, le=100), cursor: str | None = None,
                           user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session)):
    return await inbox.page(session, user.user_id, unread_only=unread_only, limit=limit, cursor=cursor)


@router.get("/unread-count")
async def unread_count(user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session)):
    return {"unread_count": await repo.unread_count(session, user.user_id)}


@router.post("/read-all")
async def read_all(user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session)):
    return await inbox.mark_all_read(session, user.user_id)


@router.get("/stream")
async def stream(user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session)):
    unread = await repo.unread_count(session, user.user_id)
    await session.rollback()  # hold no DB connection for the life of the stream
    return StreamingResponse(inbox.stream(user.user_id, unread), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.get("/templates")
async def list_templates(user: CurrentUser = Depends(require_role("ADMIN"))):
    return {"items": [{"code": t.code, "subject": t.subject, "body": t.body} for t in templates.all_templates()]}


@router.post("/{notification_id}/read")
async def read_one(notification_id: uuid.UUID, user: CurrentUser = Depends(get_current_user),
                   session: AsyncSession = Depends(get_session)):
    return await inbox.mark_read(session, user.user_id, notification_id)

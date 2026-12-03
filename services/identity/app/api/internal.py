"""Internal API: for other SERVICES, never for browsers. The gateway BLOCKS /api/identity/internal/*
(infra/apisix/apisix.yaml, route `block-internal`), and the service port is published on 127.0.0.1 only.

    GET /internal/users/{id}/contact   read-only: Notification looks up where to send an email

Design v3.0: workflow steps that change data are activities (app/workflows/activities.py), not endpoints."""

import uuid

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from smarthire_common.db import get_session
from smarthire_common.errors import NotFoundError
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import users as users_repo

router = APIRouter(prefix="/internal", tags=["internal"])


class Contact(BaseModel):
    user_id: uuid.UUID
    email: str
    roles: list[str]
    status: str  # ACTIVE / SUSPENDED: callers may choose not to email suspended users


@router.get("/users/{user_id}/contact", response_model=Contact)
async def contact(user_id: uuid.UUID, session: AsyncSession = Depends(get_session)):
    user = await users_repo.get_by_id(session, user_id)
    if user is None:
        raise NotFoundError("User not found", code="USER_NOT_FOUND")
    roles = await users_repo.get_roles(session, user_id)
    return Contact(user_id=user.id, email=user.email, roles=roles, status=user.status)

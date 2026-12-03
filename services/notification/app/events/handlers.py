"""Events -> notifications (design v3.0, Review 2: Kafka again, instead of SendEmailWorkflow).

Consumer group `notification` on applications.lifecycle and jobs.lifecycle. For each event that means
something to a user (app/domain/routing.py), in the consumer's ONE transaction (with processed_events):
    an in-app notification   always (pushed live after the commit)
    an email row, QUEUED     if Identity knows the user and they are ACTIVE; the sender loop sends it
Keys are "<event_id>:<template>": a redelivered event finds its rows and adds nothing."""

import logging
import uuid

import httpx
from smarthire_common.events import EventEnvelope
from smarthire_common.kafka import RetryLater
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.routing import EVENT_TYPES, route
from app.domain.templates import render
from app.repositories import notifications as repo
from app.services import inbox, templates

log = logging.getLogger(__name__)

CONSUMER_NAME = "notification"
TOPICS = ["applications.lifecycle", "jobs.lifecycle"]


def build_handlers(identity) -> dict:
    async def handle(session: AsyncSession, event: EventEnvelope) -> None:
        notification = route(event)
        if notification is None:
            return
        try:
            contact = await identity.contact(notification.recipient_id)
        except httpx.HTTPError as exc:
            raise RetryLater(f"Identity unavailable: {exc}") from exc  # wait for it; don't lose the email
        key = f"{event.event_id}:{notification.template}"
        template = templates.get(notification.template)
        title, body = render(template.subject, template.body, notification.variables)
        added = await repo.add_in_app(session, key=key, user_id=uuid.UUID(notification.recipient_id),
                                      template_code=notification.template, title=title, body=body,
                                      link={k: v for k, v in notification.link.items() if v})
        if added is not None:
            inbox.publish_after_commit(session, added)
        if contact is None or contact["status"] != "ACTIVE":
            log.info("no email for %s: user missing or suspended", notification.recipient_id)
            return
        await repo.queue(session, key=key, recipient=contact["email"], template_code=notification.template,
                         payload=notification.variables)

    return {event_type: handle for event_type in EVENT_TYPES}

"""Design v3.0 (Review 2): events from Kafka -> in-app notifications + emails; the sender loop; the public API.
Real Postgres and Redis; a fake Identity and a fake mailer."""

import smtplib
import uuid

import pybreaker
import pytest
from alembic import command
from smarthire_common import db
from smarthire_common.events import EventEnvelope
from sqlalchemy import text

from app.domain.routing import route
from app.domain.templates import parse, render
from app.events.handlers import build_handlers
from app.services import sending, templates

CANDIDATE, RECRUITER = str(uuid.uuid4()), str(uuid.uuid4())


class FakeIdentity:
    def __init__(self, users: dict) -> None:
        self.users = users

    async def contact(self, user_id):
        return self.users.get(user_id)


IDENTITY = FakeIdentity({CANDIDATE: {"email": "jane@example.com", "status": "ACTIVE"},
                         RECRUITER: {"email": "rita@example.com", "status": "SUSPENDED"}})


class Mailbox:
    def __init__(self, fail: int = 0) -> None:
        self.sent, self.fail = [], fail

    def __call__(self, to, subject, body):
        if self.fail:
            self.fail -= 1
            raise smtplib.SMTPServerDisconnected("down")
        self.sent.append((to, subject, body))


def submitted(job_title="SRE") -> EventEnvelope:
    return EventEnvelope(event_type="ApplicationSubmitted", producer="test", payload={
        "application_id": str(uuid.uuid4()), "job_id": str(uuid.uuid4()), "candidate_id": CANDIDATE,
        "recruiter_id": RECRUITER, "job_title": job_title})


async def handle(event: EventEnvelope) -> None:
    handlers = build_handlers(IDENTITY)
    async with db.session_scope() as s:
        await handlers[event.event_type](s, event)


async def rows(sql: str) -> list:
    async with db.session_scope() as s:
        return (await s.execute(text(sql))).all()


@pytest.fixture(autouse=True)
def closed_breaker():
    sending.breaker.close()
    yield
    sending.breaker.close()


# ---------------------------------------------------------------- schema and templates


def test_upgrade_downgrade_upgrade(migrated):
    command.downgrade(migrated, "base")
    command.upgrade(migrated, "head")


def test_models_match_migrations(migrated):
    command.check(migrated)


def test_every_routed_template_is_a_file():
    codes = set(templates.load())
    assert codes == {"APPLICATION_RECEIVED", "STAGE_CHANGED", "DECISION_MADE", "JOB_READY", "JOB_PUBLISH_FAILED"}
    assert templates.get("JOB_READY").subject == 'Your job "{job_title}" is live'


def test_template_files_need_a_subject_line():
    with pytest.raises(ValueError):
        parse("X", "Hello\n\nbody")


def test_render_is_forgiving_and_keeps_subjects_one_line():
    subject, body = render("Hi {name}", "Dear {name}, {missing}", {"name": "A\r\nBcc: x"})
    assert "\n" not in subject and body.endswith("{missing}")


def test_decisions_are_worded_for_the_candidate():
    event = EventEnvelope(event_type="ApplicationDecisionMade", producer="t", payload={
        "application_id": "a", "job_id": "j", "candidate_id": CANDIDATE, "decision": "HIRED", "job_title": "SRE"})
    assert route(event).variables["decision_message"].startswith("Congratulations! You have been selected for SRE")


# ---------------------------------------------------------------- consumer


async def test_an_event_becomes_an_in_app_notification_and_an_email_once(database):
    event = submitted()
    await handle(event)
    await handle(event)  # Kafka delivered it again
    [(title, link)] = await rows("SELECT title, link FROM in_app_notifications")
    assert title == "We received your application for SRE" and link["application_id"] == event.payload["application_id"]
    [(recipient, status)] = await rows("SELECT recipient, status FROM notification_log")
    assert (recipient, status) == ("jane@example.com", "QUEUED")


async def test_suspended_users_get_the_in_app_notification_but_no_email(database):
    await handle(EventEnvelope(event_type="JobReady", producer="t", payload={
        "job_id": str(uuid.uuid4()), "recruiter_id": RECRUITER, "title": "SRE", "status": "READY", "stages": [],
        "eligibility_rules": {}, "application_limit": None, "deadline": None, "version": 3}))
    assert len(await rows("SELECT id FROM in_app_notifications")) == 1
    assert await rows("SELECT id FROM notification_log") == []


async def test_a_new_notification_is_pushed_after_commit(database):
    from smarthire_common.redis import get_redis

    pubsub = get_redis().pubsub()
    await pubsub.subscribe(f"notifications:{CANDIDATE}")
    await pubsub.get_message(timeout=1)  # the subscribe confirmation
    await handle(submitted())
    message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=3)
    await pubsub.aclose()
    assert message is not None and "We received your application" in str(message["data"])


# ---------------------------------------------------------------- sender


async def test_due_emails_are_sent_once(database):
    await handle(submitted())
    mailbox = Mailbox()
    assert await sending.send_due(mailbox) == {"sent": 1}
    assert await sending.send_due(mailbox) == {}  # nothing due any more
    assert mailbox.sent[0][1] == "We received your application for SRE"
    assert (await rows("SELECT status, attempts FROM notification_log"))[0] == ("SENT", 1)


async def test_smtp_down_retries_later_with_backoff(database):
    await handle(submitted())
    assert await sending.send_due(Mailbox(fail=1)) == {"retry": 1}
    [(status, attempts, error, wait)] = await rows(
        "SELECT status, attempts, last_error, next_attempt_at - now() > interval '3 seconds' FROM notification_log")
    assert (status, attempts, wait) == ("QUEUED", 1, True) and "down" in error
    assert await sending.send_due(Mailbox()) == {}  # not due yet: the backoff holds it back
    assert sending.EMAIL_BACKLOG._value.get() == 1  # still waiting: what EmailBacklogGrowing watches


async def test_after_the_last_attempt_the_email_fails_and_analytics_hears_of_it(database):
    await handle(submitted())
    await db_set("UPDATE notification_log SET attempts = 5")
    assert await sending.send_due(Mailbox(fail=1)) == {"failed": 1}
    assert (await rows("SELECT status FROM notification_log"))[0] == ("FAILED",)
    [(event_type, source)] = await rows("SELECT event_type, payload->'payload'->>'source' FROM outbox")
    assert (event_type, source) == ("SystemFailure", "notification")


async def test_the_circuit_opens_after_three_failures(database):
    for _ in range(4):
        await handle(submitted())
    outcomes = await sending.send_due(Mailbox(fail=10))
    # pybreaker answers the 3rd failure itself with "circuit open" (it trips on that call): 2 retries recorded
    assert outcomes == {"retry": 2, "circuit_open": 1}
    assert sending.breaker.current_state == pybreaker.STATE_OPEN


async def db_set(sql: str) -> None:
    async with db.session_scope() as s:
        await s.execute(text(sql))


def test_backoff_doubles_up_to_five_minutes():
    assert [sending.backoff(n).seconds for n in (1, 2, 3, 10)] == [5, 10, 20, 300]


# ---------------------------------------------------------------- the API


def test_my_notifications_read_marks_and_privacy(client, tokens):
    for _ in range(2):
        client.portal.call(handle, submitted())  # as the consumer does, in the app's event loop
    me = tokens.headers(role="CANDIDATE", user_id=uuid.UUID(CANDIDATE))
    page = client.get("/notifications", headers=me).json()
    assert page["unread_count"] == 2 and len(page["items"]) == 2 and page["next_cursor"] is None
    first = page["items"][0]["id"]
    other = tokens.headers(role="CANDIDATE")
    assert client.get("/notifications", headers=other).json()["items"] == []  # only your own
    assert client.post(f"/notifications/{first}/read", headers=other).status_code == 404
    assert client.post(f"/notifications/{first}/read", headers=me).json()["read_at"] is not None
    assert client.get("/notifications/unread-count", headers=me).json() == {"unread_count": 1}
    assert len(client.get("/notifications?unread_only=true", headers=me).json()["items"]) == 1
    assert client.post("/notifications/read-all", headers=me).json() == {"marked_read": 1}
    assert client.get("/notifications?limit=1", headers=me).json()["next_cursor"] is not None
    assert client.get("/notifications").status_code == 401


def test_templates_are_for_admins(client, tokens):
    assert client.get("/notifications/templates", headers=tokens.headers(role="RECRUITER")).status_code == 403
    items = client.get("/notifications/templates", headers=tokens.headers(role="ADMIN")).json()["items"]
    assert {t["code"] for t in items} >= {"APPLICATION_RECEIVED", "DECISION_MADE"}

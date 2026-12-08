"""Sending queued emails (Step 11.3; design v3.0: a background loop in this service, no Celery, no workflow).

The consumer queues an email row; this loop picks QUEUED rows that are due and sends them. A failed
attempt moves next_attempt_at forward (5 s, doubling, at most 5 min); after MAX_ATTEMPTS the email is FAILED
and a SystemFailure event tells Analytics (the assignment's "failed tasks across ... notifications").

Never twice: the row is locked while sending (a parallel sender skips it), only a QUEUED row is sent, and
SENT is recorded in the same transaction. A CIRCUIT BREAKER guards SMTP: after 3 failures in a row it opens
and, for 30 s, nothing is tried (no point hammering a server that's down); then one attempt is let through."""

import asyncio
import logging
import smtplib
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage

import pybreaker
from opentelemetry.trace import SpanKind
from prometheus_client import Counter, Gauge
from smarthire_common.db import session_scope
from smarthire_common.events import new_event
from smarthire_common.outbox import add_outbox_event
from smarthire_common.telemetry import get_tracer

from app.domain.templates import render
from app.models import EmailStatus
from app.repositories import notifications as repo
from app.services import templates

log = logging.getLogger(__name__)
breaker = pybreaker.CircuitBreaker(fail_max=3, reset_timeout=30)  # one per process
MAX_ATTEMPTS = 6

# Dashboards and alerts (infra/prometheus/alerts.yml EmailsFailing, EmailBacklogGrowing)
EMAILS = Counter("smarthire_emails_total", "Email send attempts by outcome", ["outcome"])
EMAIL_BACKLOG = Gauge("smarthire_email_backlog", "Emails QUEUED (waiting for a first try or a retry)")
EMAIL_OLDEST_AGE = Gauge("smarthire_email_oldest_age_seconds", "Age of the oldest QUEUED email")


def backoff(attempts: int) -> timedelta:
    """Wait after the n-th failed attempt: 5 s, 10 s, 20 s ... at most 5 minutes."""
    return timedelta(seconds=min(5 * 2 ** (attempts - 1), 300))


def smtp_mailer(host: str, port: int, sender: str) -> Callable[[str, str, str], None]:
    def send(to: str, subject: str, body: str) -> None:
        message = EmailMessage()
        message["From"], message["To"], message["Subject"] = sender, to, subject
        message.set_content(body)
        # smtplib has no OpenTelemetry instrumentation: a hand-made span, the last hop of the trace
        with get_tracer().start_as_current_span("smtp send", kind=SpanKind.CLIENT,
                                                attributes={"server.address": host, "server.port": port}):
            with smtplib.SMTP(host, port, timeout=10) as smtp:
                smtp.send_message(message)

    return send


async def send(notification_id: uuid.UUID, mailer: Callable[[str, str, str], None]) -> str:
    """sent, failed (gave up), retry (later), skipped (not QUEUED any more), busy (another sender), circuit_open."""
    async with session_scope() as session:
        row = await repo.lock_for_sending(session, notification_id)
        if row is None:
            return "busy"
        if row.status != EmailStatus.QUEUED:
            return "skipped"
        template = templates.get(row.template_code)
        subject, body = render(template.subject, template.body, row.payload)
        try:
            # smtplib blocks: run it in a thread. The breaker counts failures across all sends in this process
            await asyncio.to_thread(breaker.call, mailer, row.recipient, subject, body)
        except pybreaker.CircuitBreakerError:
            return "circuit_open"  # not an attempt: nothing was tried
        except (smtplib.SMTPException, OSError) as exc:
            attempts = row.attempts + 1
            give_up = attempts >= MAX_ATTEMPTS
            await repo.record_failure(session, notification_id, f"{type(exc).__name__}: {exc}",
                                      retry_at=None if give_up else datetime.now(UTC) + backoff(attempts))
            if give_up:
                failure = {"source": "notification", "kind": "WORKFLOW_FAILED", "detail": f"email {row.notification_key}"}
                await add_outbox_event(session, new_event("SystemFailure", producer="notification", payload=failure),
                                       key=str(notification_id))
            return "failed" if give_up else "retry"
        await repo.mark_sent(session, notification_id)
    return "sent"


async def send_due(mailer, *, limit: int = 20) -> dict[str, int]:
    """One round: every due email once. Stops early while the circuit is open."""
    async with session_scope() as session:
        ids = await repo.due_ids(session, limit)
    outcomes: dict[str, int] = {}
    for notification_id in ids:
        outcome = await send(notification_id, mailer)
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        EMAILS.labels(outcome).inc()
        if outcome == "circuit_open":
            break
    async with session_scope() as session:
        backlog, oldest = await repo.queued_stats(session)
    EMAIL_BACKLOG.set(backlog)
    EMAIL_OLDEST_AGE.set(oldest)
    return outcomes


async def run_sender(mailer, interval_seconds: float) -> None:
    """The background task (lifespan): a round every `interval_seconds`, forever."""
    while True:
        try:
            if outcomes := await send_due(mailer):
                log.info("email round: %s", outcomes)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("email round failed; next round in %ss", interval_seconds)
        await asyncio.sleep(interval_seconds)

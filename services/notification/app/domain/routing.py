"""Which event becomes which notification, to whom (pure, no I/O). Design v3.0: Notification consumes the
events from Kafka (Phase 11 again, after v2's SendEmailWorkflow). Events carry user IDs, never addresses:
the email address is looked up from Identity when the email is queued (app/events/handlers.py)."""

from dataclasses import dataclass

from smarthire_common.events import EventEnvelope


@dataclass(frozen=True)
class Notification:
    template: str  # a file in app/templates/
    recipient_id: str  # a user id; Identity knows the address
    variables: dict
    link: dict  # what the in-app notification points at (application_id / job_id), for the client to open


DECISIONS = {  # the decision email's text (DECISION_MADE fills in {decision_message})
    "HIRED": "Congratulations! You have been selected for {job_title}. The team will contact you about next steps.",
    "REJECTED": "Thank you for your interest in {job_title}. After careful consideration, the team has decided "
                "not to move forward with your application.",
}

EVENT_TYPES = ("ApplicationSubmitted", "ApplicationStageChanged", "ApplicationDecisionMade", "JobReady", "JobPublishFailed")


def route(event: EventEnvelope) -> Notification | None:
    """None: no notification for this event."""
    p = event.payload
    job_title = p.get("job_title") or "the job"  # job_title is optional in the schemas
    application = {"application_id": p.get("application_id"), "job_id": p.get("job_id")}
    match event.event_type:
        case "ApplicationSubmitted":
            return Notification("APPLICATION_RECEIVED", p["candidate_id"], {"job_title": job_title}, application)
        case "ApplicationStageChanged":
            return Notification("STAGE_CHANGED", p["candidate_id"], {"job_title": job_title, "to_stage": p["to_stage"]},
                                application)
        case "ApplicationDecisionMade":
            message = DECISIONS[p["decision"]].format(job_title=job_title)
            return Notification("DECISION_MADE", p["candidate_id"], {"job_title": job_title, "decision_message": message},
                                application)
        case "JobReady":
            return Notification("JOB_READY", p["recruiter_id"], {"job_title": p["title"]}, {"job_id": p["job_id"]})
        case "JobPublishFailed":
            return Notification("JOB_PUBLISH_FAILED", p["recruiter_id"], {"reason": p["reason"]}, {"job_id": p["job_id"]})
    return None

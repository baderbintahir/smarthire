"""Write docs/code-flows.md: every flow of SmartHire as an ordered list of links into the code.

    python3 scripts/code_flows.py        (or: make code-flows)

Each step names a file and the text to find in it ("anchors"). The script looks the line up every time,
so the links follow the code when lines move. If an anchor is no longer found (a function was renamed
or removed), the script stops with an error: fix the step here, then run it again.

An anchor is a string, or a tuple of strings searched one after the other (the first match of the
first string, then the next string AFTER it): ("class JobClosingWorkflow", "async def commit") finds
the commit of that class, not of the class above it.

Links are relative to docs/ with #L<line>: they open at the line on GitHub and in VS Code's Markdown
preview. Standard library only (the host's python3 may be 3.9)."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "code-flows.md"

S = "services/"
LIB = "libs/smarthire_common/smarthire_common/"
ORC = S + "orchestrator/app/workflows/"

# (title, one-line summary, where to watch it live, [(what happens, file, anchor), ...])
FLOWS = [
    ("Startup: what every service runs",
     "Before any request: each service's lifespan starts its HTTP API plus background tasks.",
     "`docker compose logs <service>`",
     [
         ("Application's lifespan: Temporal client to START workflows (by name)", S + "application/app/main.py", "workflow_starter(settings"),
         ("... a worker that RUNS this service's activities on application-tq", S + "application/app/main.py", "start_activity_worker("),
         ("... the outbox relay: outbox rows -> Kafka", S + "application/app/main.py", "start_outbox_relay("),
         ("Orchestrator: only a worker on orchestrator-tq that runs every workflow", S + "orchestrator/app/main.py", "start_worker("),
         ("The activity worker helper (one per service, its own <svc>-tq)", LIB + "workflows.py", "def start_activity_worker"),
         ("Payload encryption: every Temporal client/worker uses this converter", LIB + "codec.py", "def converter_from"),
         ("Analytics: a Kafka consumer instead of workflows", S + "analytics/app/main.py", "start_consumer("),
         ("Notification: Kafka consumer + email sender loop + relay", S + "notification/app/main.py", "run_sender("),
     ]),
    ("Every request: gateway and token checks",
     "APISIX verifies the JWT and revocation; then the service checks it again plus roles and ownership.",
     "Jaeger, service `gateway`",
     [
         ("Routes, upstreams, auth plugin chain (openid-connect -> denylist -> rate limit)", "infra/apisix/apisix.yaml", "plugin_configs:"),
         ("Gateway revocation check in Redis (denylist:{jti}, revoked_before:{sub})", "infra/apisix/plugins/smarthire-denylist.lua", "function _M.access"),
         ("In the service: FastAPI dependency that verifies the token", LIB + "auth.py", "async def get_current_user"),
         ("Signature, issuer, audience, denylist, revoked_before", LIB + "auth.py", "async def verify_token"),
         ("Role check used by routers (Depends(require_role(...)))", LIB + "auth.py", "def require_role"),
         ("Ownership check used by services", LIB + "auth.py", "def ensure_owner"),
     ]),
    ("Register (RegistrationWorkflow)",
     "A plain HTTP request starts a workflow; its commit creates the user; then Candidate makes the profile.",
     "Temporal UI: type RegistrationWorkflow; Kafka UI: identity.users",
     [
         ("Router: POST /auth/register", S + "identity/app/api/auth.py", "async def register"),
         ("Service: validate, hash the password, start the workflow by name", S + "identity/app/services/registration.py", "async def register_user"),
         ("Id = uuid5 of the natural key", LIB + "workflow_ids.py", "def workflow_id"),
         ("Update-with-Start + `commit`; errors -> HTTP answers", LIB + "workflows.py", "async def run("),
         ("Workflow commit -> activity create_user (identity-tq)", ORC + "identity.py", ("class RegistrationWorkflow", "async def commit")),
         ("Commit-once logic shared by all workflows", ORC + "base.py", "async def run_commit"),
         ("Activity create_user (runs inside Identity)", S + "identity/app/workflows/activities.py", '@step("create_user")'),
         ("One transaction: user + roles + UserRegistered in the outbox", S + "identity/app/services/registration.py", "async def create_user"),
         ("Workflow run: follow-up create_candidate_profile (candidate-tq)", ORC + "identity.py", ("class RegistrationWorkflow", "async def run")),
         ("Activity create_candidate_profile (runs inside Candidate)", S + "candidate/app/workflows/activities.py", '@step("create_candidate_profile")'),
     ]),
    ("Login, refresh, logout (no workflow)",
     "Plain writes: nobody else reacts, so no workflow and no event.",
     "Redis keys identity:session:*",
     [
         ("Router: POST /auth/login (sets the refresh cookie)", S + "identity/app/api/auth.py", "async def login"),
         ("Password check, rate limit, session in Redis, access token", S + "identity/app/services/sessions.py", "async def login"),
         ("Router: POST /auth/refresh", S + "identity/app/api/auth.py", "async def refresh"),
         ("Rotation in one Lua script; reuse -> session deleted", S + "identity/app/services/sessions.py", "async def refresh"),
         ("Logout-all: delete sessions + revoked_before", S + "identity/app/services/sessions.py", "async def logout_all"),
         ("Admin: revoke one token / suspend a user", S + "identity/app/services/admin.py", "async def suspend_user"),
     ]),
    ("Add or revoke a role (RoleChangeWorkflow)",
     "Same pattern as register; the workflow may run again later (rerunnable).",
     "Temporal UI: type RoleChangeWorkflow",
     [
         ("Router: POST /users/me/roles", S + "identity/app/api/users.py", "async def add_my_role"),
         ("Service: start RoleChangeWorkflow by name", S + "identity/app/services/accounts.py", "async def grant_role"),
         ("Workflow commit -> grant_role / revoke_role", ORC + "identity.py", ("class RoleChangeWorkflow", "async def commit")),
         ("Activity grant_role (Identity)", S + "identity/app/workflows/activities.py", '@step("grant_role")'),
         ("Transaction: user_roles row + RoleGranted in the outbox", S + "identity/app/services/accounts.py", "async def ensure_role"),
         ("Workflow run: CANDIDATE granted -> create_candidate_profile", ORC + "identity.py", ("class RoleChangeWorkflow", "async def run")),
     ]),
    ("Create and publish a job (JobPublishingWorkflow, a saga)",
     "Commit = PROCESSING; then enrichment, vectors, READY. A failing step undoes the finished ones in reverse.",
     "Temporal UI: type JobPublishingWorkflow (each activity with its queue); Mailpit: JOB_READY",
     [
         ("Router: POST /jobs (a plain write: DRAFT)", S + "job/app/api/jobs.py", "async def create_job"),
         ("Router: POST /jobs/{id}/publish -> 202", S + "job/app/api/jobs.py", "async def publish_job"),
         ("Service: start JobPublishingWorkflow by name", S + "job/app/services/jobs.py", "async def publish_job"),
         ("Workflow commit -> request_publish (job-tq)", ORC + "job.py", ("class JobPublishingWorkflow", "async def commit")),
         ("Activity request_publish (Job)", S + "job/app/workflows/activities.py", '@step("request_publish")'),
         ("Transaction: DRAFT/FAILED -> PROCESSING at that version", S + "job/app/services/publishing.py", "async def start_processing"),
         ("Workflow run: the saga steps and the compensations", ORC + "job.py", ("class JobPublishingWorkflow", "async def run")),
         ("Activity sync_job_replica (Application keeps a copy of the job)", S + "application/app/workflows/activities.py", '@step("sync_job_replica")'),
         ("Activity build_structured_job (skills, sections)", S + "job_enrichment/app/workflows/activities.py", '@step("build_structured_job")'),
         ("... its work", S + "job_enrichment/app/services/enrichment.py", "async def build"),
         ("Activity index_job_vector (Qdrant)", S + "semantic_index/app/workflows/activities.py", '@step("index_job_vector")'),
         ("Activity mark_ready / mark_failed (Job)", S + "job/app/workflows/activities.py", '@step("mark_ready")'),
         ("Transaction: READY or FAILED + JobReady / JobPublishFailed in the outbox", S + "job/app/services/publishing.py", "async def finish_publishing"),
         ("Compensation: delete_job_vector", S + "semantic_index/app/workflows/activities.py", '@step("delete_job_vector")'),
         ("Compensation: delete_structured_job", S + "job_enrichment/app/workflows/activities.py", '@step("delete_structured_job")'),
     ]),
    ("Close a job (JobClosingWorkflow)",
     "Commit = CLOSED; then open applications close and their workflows are signalled.",
     "Temporal UI: type JobClosingWorkflow",
     [
         ("Router: POST /jobs/{id}/close", S + "job/app/api/jobs.py", "async def close_job"),
         ("Service: start JobClosingWorkflow by name", S + "job/app/services/jobs.py", "async def close_job"),
         ("Workflow commit -> close_job (job-tq)", ORC + "job.py", ("class JobClosingWorkflow", "async def commit")),
         ("Transaction: READY -> CLOSED + JobClosed in the outbox", S + "job/app/services/publishing.py", "async def close"),
         ("Workflow run: close applications, signal job_closed, close vectors", ORC + "job.py", ("class JobClosingWorkflow", "async def run")),
         ("Activity close_job_applications (Application)", S + "application/app/services/replica.py", "async def close_job"),
     ]),
    ("Upload a resume (ResumeProcessingWorkflow)",
     "File to MinIO first, then the commit registers it; parsing and indexing follow.",
     "Temporal UI: type ResumeProcessingWorkflow; GET /api/candidates/me/resumes -> PARSED",
     [
         ("Router: POST /candidates/me/resumes (multipart) -> 202", S + "candidate/app/api/candidates.py", "async def upload_resume"),
         ("Service: type/size checks, upload to MinIO, start the workflow", S + "candidate/app/services/candidates.py", "async def upload_resume"),
         ("Workflow commit -> register_resume (candidate-tq)", ORC + "candidate.py", ("class ResumeProcessingWorkflow", "async def commit")),
         ("Transaction: old resume inactive, new one active", S + "candidate/app/services/candidates.py", "async def register_resume"),
         ("Workflow run: parse_resume (resume-tq) -> index_resume (semantic-tq)", ORC + "candidate.py", ("class ResumeProcessingWorkflow", "async def run")),
         ("Activity parse_resume (runs in the candidate-parser container)", S + "candidate/app/workflows/activities.py", '@step("parse_resume")'),
         ("Download, extract text, skills, experience -> PARSED", S + "candidate/app/services/parsing.py", "async def parse_resume"),
         ("Activity index_resume (vectors from the resume text)", S + "semantic_index/app/services/indexing.py", "async def index_resume"),
         ("A step that gave up -> record_resume_failure (+ SystemFailure event)", S + "candidate/app/workflows/activities.py", '@step("record_resume_failure")'),
     ]),
    ("Apply to a job (ApplicationWorkflow)",
     "The busiest flow: idempotency key, checks, commit with a quota lock, scoring, SCREENING, events.",
     "Temporal UI: type ApplicationWorkflow; Kafka UI: applications.lifecycle; Mailpit; Jaeger",
     [
         ("Router: POST /applications (Idempotency-Key) -> 202", S + "application/app/api/applications.py", "async def apply"),
         ("Same key seen before? Answer as the first time (Redis)", S + "application/app/services/applications.py", "async def apply"),
         ("Checks: job open (own replica), not own job, profile + eligibility (Candidate)", S + "application/app/services/applications.py", "async def submit"),
         ("Start ApplicationWorkflow by name, id = (job, candidate)", S + "application/app/services/applications.py", "workflows.run("),
         ("Workflow commit -> submit (application-tq)", ORC + "application.py", ("class ApplicationWorkflow", "async def commit")),
         ("Activity submit (Application)", S + "application/app/workflows/activities.py", '@step("submit")'),
         ("@step: a 4xx error becomes a non-retryable BusinessError", LIB + "activities.py", "def step"),
         ("Transaction: quota lock, insert, history, ApplicationSubmitted in the outbox", S + "application/app/services/steps.py", "async def submit"),
         ("Workflow run: score, or stop on withdraw / job_closed", ORC + "application.py", ("class ApplicationWorkflow", "async def run")),
         ("Activity score_application (Scoring)", S + "scoring/app/workflows/activities.py", '@step("score_application")'),
         ("Rules + meaning score; score + CandidateScored in one Mongo transaction", S + "scoring/app/services/scoring.py", "async def score_application"),
         ("Activity record_score_and_advance -> SCREENING + ApplicationStageChanged", S + "application/app/services/steps.py", "async def record_score_and_advance"),
     ]),
    ("Recruiter actions: board, stage, decision, notes; candidate withdraw",
     "Stage/decision/withdraw change what others react to -> ApplicationActionWorkflow. Notes are plain writes.",
     "Temporal UI: type ApplicationActionWorkflow; Mailpit (stage and decision emails)",
     [
         ("Router: GET /jobs/{id}/applications (the board)", S + "application/app/api/applications.py", "async def job_board"),
         ("Router: PATCH /applications/{id}/stage", S + "application/app/api/applications.py", "async def change_stage"),
         ("Service: start ApplicationActionWorkflow, id = (stage, app, version)", S + "application/app/services/applications.py", "async def change_stage"),
         ("Workflow commit -> change_stage / decide / withdraw", ORC + "application.py", ("class ApplicationActionWorkflow", "async def commit")),
         ("Workflow run: withdraw signals the ApplicationWorkflow", ORC + "application.py", ("class ApplicationActionWorkflow", "async def run")),
         ("Transaction: version check, stage, history, ApplicationStageChanged", S + "application/app/services/steps.py", "async def change_stage"),
         ("Transaction: HIRED/REJECTED, quota -1, ApplicationDecisionMade", S + "application/app/services/steps.py", "async def decide"),
         ("Transaction: WITHDRAWN, quota -1", S + "application/app/services/steps.py", "async def withdraw"),
         ("Notes: a plain write, no workflow", S + "application/app/services/applications.py", "async def add_note"),
     ]),
    ("Events: outbox -> Kafka -> consumers",
     "How every event travels after its transaction committed. Shared by all producers and consumers.",
     "Kafka UI http://localhost:8085 (topics, consumer groups, lag)",
     [
         ("The event envelope (id, type, time, trace context, payload)", LIB + "events.py", "def new_event"),
         ("Written in the caller's transaction", LIB + "outbox.py", "async def add_outbox_event("),
         ("Relay loop: unpublished rows -> Kafka, marked after Kafka confirms", LIB + "outbox.py", "class OutboxRelay"),
         ("Producer side: schema from Schema Registry, idempotent producer", LIB + "outbox.py", "class KafkaSender"),
         ("Scoring and AI assistant: the same outbox in MongoDB", LIB + "mongo_outbox.py", "async def add_outbox_event"),
         ("Consumer loop", LIB + "kafka.py", ("class EventConsumer", "async def run")),
         ("One message: decode, pick the handler, retries, DLQ", LIB + "kafka.py", "async def handle_message"),
         ("processed_events + handler in ONE transaction (duplicates skipped)", LIB + "kafka.py", "async def process"),
         ("Poison message -> <topic>.dlq + SystemFailure", LIB + "kafka.py", "async def dead_letter"),
     ]),
    ("Analytics: facts and metrics",
     "Every event becomes a row in a TimescaleDB hypertable; every metric is computed from it.",
     "GET /api/analytics/metrics; Grafana Business dashboard",
     [
         ("Topics and handlers of the `analytics` consumer group", S + "analytics/app/events/handlers.py", "TOPICS = "),
         ("Insert into facts (only the fields metrics need)", S + "analytics/app/services/facts.py", "async def record"),
         ("Hypertable + continuous aggregates (the migration)", S + "analytics/alembic/versions/0005_timescale.py", "AGGREGATES = {"),
         ("Router: GET /analytics/metrics", S + "analytics/app/api/metrics.py", "async def get_metrics"),
         ("Cached 10 s in Redis", S + "analytics/app/services/metrics.py", "async def cached"),
         ("Every metric computed with SQL", S + "analytics/app/services/metrics.py", "async def compute"),
     ]),
    ("Notifications: in-app + email",
     "Kafka event -> template + recipient -> in-app row + email row -> live push (SSE) and the sender loop.",
     "GET /api/notifications/stream (SSE); Mailpit http://localhost:8025",
     [
         ("Which event -> which template, recipient, variables", S + "notification/app/domain/routing.py", "def route"),
         ("Handler: contact lookup, in-app row, queued email (one transaction)", S + "notification/app/events/handlers.py", "def build_handlers"),
         ("Templates are files (subject on the first line)", S + "notification/app/services/templates.py", "def load"),
         ("After commit: PUBLISH on Redis notifications:{user_id}", S + "notification/app/services/inbox.py", "def publish_after_commit"),
         ("Router: GET /notifications/stream (SSE)", S + "notification/app/api/notifications.py", "async def stream"),
         ("The stream: subscribe, then yield each new notification", S + "notification/app/services/inbox.py", "async def stream"),
         ("Router: list, unread count, mark read", S + "notification/app/api/notifications.py", "async def my_notifications"),
         ("Sender loop: due emails each round + metrics", S + "notification/app/services/sending.py", "async def send_due"),
         ("One email: lock, send (breaker), SENT / retry with backoff / FAILED", S + "notification/app/services/sending.py", "async def send("),
     ]),
    ("BFF: one screen from several services",
     "API composition: the BFF calls services in parallel with the user's token; a slow one becomes `degraded`.",
     "GET /api/bff/applications/{id}",
     [
         ("Router: GET /bff/applications/{id}", S + "bff_web/app/api/bff.py", "async def application_view"),
         ("Application first (access check), then the rest in parallel", S + "bff_web/app/services/screens.py", "async def application_view"),
         ("Recruiter dashboard: jobs + metrics + per-job counts", S + "bff_web/app/services/screens.py", "async def recruiter_dashboard"),
     ]),
    ("Semantic search",
     "Search by meaning in Qdrant; the service picks the filters, never the caller.",
     "POST /api/semantic/search; Qdrant dashboard http://localhost:6333/dashboard",
     [
         ("Router: POST /semantic/search (recruiter: a job's applicants)", S + "semantic_index/app/api/semantic.py", "async def search_applicants"),
         ("Applicants come from Application with the caller's token", S + "semantic_index/app/services/search.py", "async def search_applicants"),
         ("Router: POST /semantic/retrieve (filters from the token)", S + "semantic_index/app/api/semantic.py", "async def retrieve"),
         ("Text -> 384 numbers", S + "semantic_index/app/services/embedding.py", "async def embed_one"),
         ("Similarity used by Scoring (internal read)", S + "semantic_index/app/services/search.py", "async def similarity"),
     ]),
    ("AI assistant: a question, and a ranking job",
     "A LangGraph graph classifies, gathers with the user's token and streams Claude's answer over SSE. "
     "Ranking all applicants is a workflow.",
     "POST /api/assistant/recruiter (SSE); Temporal UI: type AssistantRankingWorkflow",
     [
         ("Router: POST /assistant/recruiter", S + "ai_assistant/app/api/assistant.py", "async def ask_recruiter"),
         ("Prepare the conversation and stream the answer as SSE", S + "ai_assistant/app/services/chat.py", "async def stream_answer"),
         ("Graph: classify -> gather -> generate", S + "ai_assistant/app/graphs/agents.py", "def build"),
         ("Gather: tools call public APIs with the user's token", S + "ai_assistant/app/graphs/agents.py", "async def gather_node"),
         ("Generate: Claude, tokens streamed out", S + "ai_assistant/app/graphs/agents.py", "async def generate_node"),
         ("Router: POST /assistant/jobs (rank all applicants) -> 202", S + "ai_assistant/app/api/assistant.py", "async def start_job"),
         ("Service: start AssistantRankingWorkflow by name", S + "ai_assistant/app/services/assistant_jobs.py", "async def start"),
         ("Workflow: create, rank in batches of 25, finish / fail", ORC + "assistant.py", ("class AssistantRankingWorkflow", "async def run")),
         ("Activity rank_batch (AI assistant)", S + "ai_assistant/app/services/assistant_jobs.py", "async def rank_batch"),
     ]),
]


def find_line(path: str, anchor) -> int:
    lines = (ROOT / path).read_text(encoding="utf-8").splitlines()
    parts = anchor if isinstance(anchor, tuple) else (anchor,)
    start = 0
    found = -1
    for part in parts:
        found = next((i for i in range(start, len(lines)) if part in lines[i]), -1)
        if found < 0:
            raise LookupError(f"{path}: anchor {part!r} not found (after line {start})")
        start = found + 1
    return found + 1  # 1-based


def slug(title: str) -> str:
    """GitHub's heading id: lowercase, drop punctuation, each space becomes '-' (repeats are kept)."""
    kept = "".join(c for c in title.lower() if c.isalnum() or c in " -_")
    return kept.replace(" ", "-")


def main() -> None:
    out = [
        "# Code flows: follow a flow through the code",
        "",
        "Generated by `scripts/code_flows.py` (`make code-flows`); do not edit by hand. Each link opens the file at",
        "the line (on GitHub, and in VS Code's Markdown preview: `Cmd+Shift+V`, then click). The `path:line` next to",
        "it works with `Cmd+P` in VS Code or Cmd+click in a terminal. Read a flow top to bottom: that is the order",
        "the code runs in. The design behind each flow is in [architecture.html](architecture.html#flows).",
        "",
        "Legend: **Router** = HTTP only (`app/api`), **Service** = business rules (`app/services`), **Workflow** =",
        "orchestrator code (`services/orchestrator/app/workflows`), **Activity** = a named step that runs inside the",
        "service that owns the data, on its `<service>-tq`.",
        "",
        "## Flows",
        "",
    ]
    out += [f"{n}. [{title}](#{slug(title)})" for n, (title, *_rest) in enumerate(FLOWS, 1)]
    errors = []
    for title, summary, live, steps in FLOWS:
        out += ["", f"## {title}", "", summary, "", f"Watch it live: {live}", ""]
        for n, (what, path, anchor) in enumerate(steps, 1):
            try:
                line = find_line(path, anchor)
            except (LookupError, FileNotFoundError) as err:
                errors.append(f"[{title}] step {n}: {err}")
                continue
            out.append(f"{n}. {what}: [`{Path(path).name}`](../{path}#L{line}) `{path}:{line}`")
    if errors:
        sys.exit("Stale steps, fix them in scripts/code_flows.py:\n  " + "\n  ".join(errors))
    OUT.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"Wrote {OUT.relative_to(ROOT)}: {len(FLOWS)} flows, {sum(len(f[3]) for f in FLOWS)} steps")


if __name__ == "__main__":
    main()

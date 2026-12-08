# SmartHire

A recruitment platform built as a set of microservices: recruiters publish jobs, candidates apply, and the
system scores, advances, notifies and reports. It is a learning project, built step by step to practise
distributed backends: database per service, workflow-first writes on Temporal, events on Kafka, idempotent steps,
sagas, and observability.

## Documentation

Read the docs as a website: **https://baderbintahir.github.io/smarthire/** (architecture and API walkthrough, published from `docs/` by GitHub Pages).

| Document | What it is |
| --- | --- |
| [`docs/architecture.html`](docs/architecture.html) | **The design**: diagrams, the 19 end-to-end flows, workflows, events, schemas, Redis keys, API reference. Open it in a browser (works offline). |
| [`docs/code-flows.md`](docs/code-flows.md) | **Navigate the code by flow**: each flow (register, publish, apply, events, notifications, ...) as ordered links to the exact functions, in the order they run. |
| [`docs/implementation-plan.md`](docs/implementation-plan.md) | The step-by-step build plan, the database design (Appendix E) and the architecture decisions (Appendix F). |
| [`docs/api-walkthrough.md`](docs/api-walkthrough.md) ([web version](https://baderbintahir.github.io/smarthire/api-walkthrough.html)) | **Every API call in order** to test the whole flow: method, path, token, body, what each step saves. |
| [`docs/part-a-checkpoint.md`](docs/part-a-checkpoint.md) | Part A checkpoint: what works, how it was tested, load and chaos results. |
| [`CLAUDE.md`](CLAUDE.md) | Working agreement, architecture rules, progress tracker and decisions log. |
| [`postman/`](postman) | Postman collection for the public API (folders follow the demo flow) and a fictional sample resume. |

## Architecture in one paragraph

Clients call **Apache APISIX** (`:8000`), which verifies the JWT, checks revocation in Redis and applies rate
limits. Behind it, eleven FastAPI services each own their data (one Postgres schema and DB user per service, a
MongoDB database, or Qdrant): identity, job, job_enrichment, candidate, application, scoring, notification, analytics,
semantic_index (search by meaning), ai_assistant (recruiter and candidate assistants on Claude, streamed over SSE)
and bff_web. The **orchestrator** holds every **Temporal** workflow definition. A change other services react to
(register, publish, apply, ...) is the first step of a workflow: the service starts it **by name** with its own
Temporal client (Update-with-Start, workflow id = uuid5 of the natural key) and waits for the commit; every step is
a named **activity** that runs inside the service owning the data, on that service's task queue (`<service>-tq`),
retried until done. If Temporal is down, the request gets 503 and nothing is written. Facts others only need to
know travel as **Kafka** events (Schema Registry, written to an outbox in the activity's transaction): Analytics
stores them in a **TimescaleDB** hypertable and computes every metric from them, and Notification turns them into
emails and in-app notifications (pushed live over SSE). Design v3.0; no Celery. Traces go to Jaeger, metrics to
Prometheus and Grafana.

## Run it locally

Prerequisites: Docker with Compose, Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env      # then fill in the passwords (placeholders only in the example)
make keys                 # Identity's token key + the Temporal payload key (secrets/, gitignored)
# optional: ANTHROPIC_API_KEY=... in .env for the AI assistant (without it the assistant answers 503,
#           score explanations still work, and every hiring flow is unaffected)
make up                   # build and start everything (Postgres with TimescaleDB is built locally; the first
                          # start also downloads the embedding model and creates the Kafka topics and schemas)
make ps                   # wait until the services are healthy
```

Admins can't self-register. Create one with:

```bash
docker compose exec -it identity python -m app.cli create-admin admin@example.com
```

## Walk through the whole flow

**Step-by-step list of all 67 requests: [`docs/api-walkthrough.md`](docs/api-walkthrough.md), or the [web version](https://baderbintahir.github.io/smarthire/api-walkthrough.html) with search.**

The Postman collection (`postman/SmartHire.postman_collection.json`) is the runnable version of the flows in
[`docs/architecture.html`](docs/architecture.html). Its folders are in demo order, and test scripts save tokens,
ids and versions into variables, so you can click through it or use **Run collection**.

Before you start:

1. `make up` and wait until `make ps` shows the services healthy.
2. Create an admin whose password matches the collection's `password` variable (`ChangeMe123!`), or change the variable:
   `docker compose exec -it identity python -m app.cli create-admin admin@example.com`
3. Import the collection. For **Run collection**, set a delay of about 2500 ms between requests: publishing,
   resume parsing and scoring happen in the background.
4. Running it again is fine: pre-request scripts register fresh emails every run.

| Folder | What happens | Where to see it |
| --- | --- | --- |
| 1 Auth | Register a candidate and a recruiter (RegistrationWorkflow: Candidate creates the profile), log in, update a name, the recruiter adds the CANDIDATE role and refreshes (RoleChangeWorkflow) | Temporal UI (workflow ids are UUIDs; filter by type), Kafka UI topic `identity.users` |
| 2 Jobs | Create and update a job, publish it: 202, PROCESSING, then READY when the publishing saga finishes | Temporal UI, JobPublishingWorkflow and its named activities; Mailpit (JOB_READY to the recruiter) |
| 3 Candidate | Profile, resume upload (202); parsed in the background | "List my resumes" shows PARSED |
| 4 Applications | Apply (202), the same Idempotency-Key returns the same application, the recruiter can't apply to their own job (403); "Get application" shows SCREENING and a score once the application workflow ran | Temporal UI, ApplicationWorkflow; Kafka UI topic `applications.lifecycle`; Mailpit |
| 5 Recruiter | Board, move a stage, add a note, hire | Mailpit (stage and decision emails) |
| 6 BFF | One screen composed from Application, Candidate and Scoring | `degraded` is empty while everything is up |
| 7 Analytics | Metrics computed from the facts Analytics reads from Kafka (TimescaleDB, cached 10 s) | Grafana, Business dashboard |
| 8 Search & AI assistant | Semantic search, the recruiter and candidate assistants (SSE), a background ranking job | 503 `LLM_UNAVAILABLE` without `ANTHROPIC_API_KEY` |
| 9 Notifications | The candidate's in-app notifications: list, unread count, mark read, mark all read | `GET /api/notifications/stream` pushes new ones live (SSE) |
| 10 Wrap up | Close the job, try to withdraw (409: a decided application is final), log out | |
| 11 Admin | Log in as admin, revoke one access token, suspend the candidate, grant and revoke a role, list email templates | the candidate's old token now gets 401 |

Every request is traced: in Jaeger, pick the `gateway` service to follow one request through the services, the
workflow and every activity it ran, and the Kafka consumers that handled its events. Folder 12 calls internal read
endpoints directly (not through the gateway).

## Tools

| Tool | URL |
| --- | --- |
| API (through the gateway) | http://localhost:8000/api |
| Temporal UI | http://localhost:8088 |
| MinIO console | http://localhost:9001 |
| Mailpit (sent emails) | http://localhost:8025 |
| Kafka UI (topics, consumer groups) | http://localhost:8085 |
| Schema Registry | http://localhost:8081 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3001 |
| Qdrant dashboard (vectors) | http://localhost:6333/dashboard |

The gateway (`:8000`) is the one public entry point; every other port is published on `127.0.0.1` only.

## Tests

```bash
make test s=identity      # one service's tests (real Postgres/Redis in throwaway containers)
make test s=common        # the shared library, libs/smarthire_common
make test-gateway         # gateway checks against the running stack
make test-workflows       # workflows end to end against the running stack
make test-e2e             # the whole journey through the gateway, AI assistant included
make test-contracts       # every activity a workflow calls is registered on its queue (no stack needed)
```

`make help` lists everything else (migrations, logs, load and chaos tests).

## Repository layout

```
services/<name>/        one folder per service: app/{api,domain,services,repositories,models,schemas,events,workflows},
                        alembic/ migrations, tests/; services/_template is the copy-me starting point
libs/smarthire_common/  the shared chassis: auth, db, Temporal (starter, activities, codec), events (outbox, Kafka),
                        telemetry
infra/                  APISIX, Postgres (TimescaleDB) and MinIO init, Kafka topics, Schema Registry, Prometheus, Grafana
tests/                  cross-service suites: gateway, workflows (end to end), load (Locust) and chaos
examples/               small standalone demos (Temporal hello world)
docs/                   design and plan (see above)
postman/                API collection
```

# SmartHire — Step-by-Step Implementation Plan

A beginner-friendly guide to building the SmartHire microservice backend from an empty folder to a working, observable, AI-enabled system, using Claude in VS Code as your pair programmer.

> **Revision 2 (2026-10-14), after the week-1 supervisor review.** Changes: the gateway is a
> prebuilt product (**Apache APISIX**) instead of a hand-written FastAPI proxy (Phase 4 rewritten);
> API composition lives in a **BFF service** (new Phase 12B), never in the gateway; revoked tokens
> are **blocked at the gateway** using Redis (Phase 4.3, Appendix F.3); explicit guidance on
> **Kafka vs Temporal** including observability (Appendix F.2, Phase 13); **online vs offline** paths
> in the AI Assistant (Appendix F.5, Phase 16). Rationale for every change: **Appendix F**.

---

## How to use this plan

### The golden rule
**You drive, Claude assists.** Do one step at a time. Never ask Claude to build a whole service in one go. Small steps mean you read, run, and understand every line before moving on.

### The loop for every step
1. **Read the step**: goal, concept, and tasks.
2. **Learn the concept first.** Ask Claude: *"Before writing code, explain [concept] in simple terms and how it applies to this step."*
3. **Ask Claude to implement** using the prompt given in the step (adapt as needed).
4. **Read the generated code.** Ask Claude to explain any line you don't understand.
5. **Run it and verify** using the "Done when" checklist.
6. **Break it on purpose** (stop a container, send bad input) and watch what happens.
7. **Commit** with the suggested message.
8. **Answer the "Check your understanding" questions** without looking. If you can't, ask Claude.

### Prompt habits that make you learn faster
- *"Explain what you are about to do and why, then wait for my OK."*
- *"Keep it minimal. Only what this step needs."*
- *"Add short comments explaining non-obvious lines."*
- *"What would break if I removed this line?"*
- *"Show me how to test this manually with curl."*
- *"I got this error: [paste]. Explain the cause before fixing it."*

### Timeline mapping

| Week | Phases | Outcome |
| --- | --- | --- |
| 1 | 0–6 | Foundation, chassis library, Identity, Gateway (APISIX), Job, Candidate |
| 2 | 7–9 | Kafka + outbox, Application Service, Temporal + Job Publishing workflow |
| 3 | 10–14 | Scoring, Application workflow, Notification, Analytics, BFF (12B), Observability, Reliability |
| 4 | 15 | Semantic Index (embeddings, vector search) |
| 5 | 16–17 | AI Assistant, testing, documentation |

If a phase takes longer, that is fine. Understanding matters more than speed.

---

## Technology choices

| Concern | Tool | Why this choice |
| --- | --- | --- |
| Language / framework | Python 3.12, FastAPI | Async, type hints, auto-generated API docs |
| Dependency management | `uv` | Fast, simple, one tool for venvs and packages |
| Relational DB | PostgreSQL 16 | Transactions, constraints, row locks |
| ORM / migrations | SQLAlchemy 2.0 (async) + asyncpg, Alembic | Industry standard for Python |
| Validation / config | Pydantic v2, pydantic-settings | Request models and env-based config |
| Document DB (NoSQL) | MongoDB + Motor | Flexible nested documents |
| Cache / rate limits / denylist | Redis | Fast key-value with expiry |
| Task queue | Celery + RabbitMQ | Background tasks with retries |
| Event streaming | Kafka (KRaft mode) + Confluent Schema Registry, `confluent-kafka` client | Durable events with schema contracts |
| Workflows | Temporal + `temporalio` SDK | Durable sagas with retries and compensation |
| Object storage | MinIO (S3-compatible) | Resume files |
| Email testing | Mailpit | Catches emails locally with a web UI |
| API gateway | Apache APISIX (standalone mode, declarative YAML) | Open source; JWT via JWKS, Redis rate limiting, request IDs, path rewrite, SSE; config lives in git (Appendix F.4) |
| API composition | BFF service (FastAPI) + event-fed replicas | Gateway stays free of business logic (Appendix F.1) |
| Vector DB (Part B) | Qdrant | Simple, runs in Docker, metadata filters |
| Embeddings (Part B) | `sentence-transformers` (local) or provider API | Local is free; provider is higher quality |
| AI agents (Part B) | LangGraph + LangChain chat model (OpenAI / Groq / Anthropic) | Agent graphs with tools |
| Observability | OpenTelemetry, Jaeger, Prometheus, Grafana | Traces, metrics, dashboards |
| Testing | pytest, pytest-asyncio, httpx, Testcontainers | Unit, component, integration |
| Load testing | Locust | Simulate hiring spikes in Python |
| Containers | Docker, Docker Compose | One command to run everything |

---

## Final repository structure

You will build towards this layout. Do not create it all at once; each phase adds its part.

```
smarthire/
├── CLAUDE.md                     # Project context for Claude (Phase 0)
├── docs/
│   └── implementation-plan.md    # This plan (Claude reads schemas from Appendix E)
├── README.md
├── docker-compose.yml            # Infrastructure + services
├── .env.example
├── Makefile                      # Shortcuts: make up, make test, make logs
├── libs/
│   └── smarthire_common/         # Shared chassis library
│       ├── pyproject.toml
│       └── smarthire_common/
│           ├── config.py
│           ├── logging.py
│           ├── db.py
│           ├── errors.py
│           ├── health.py
│           ├── auth.py           # JWT verification, role/ownership helpers
│           ├── outbox.py         # Outbox model + relay
│           ├── kafka.py          # Producer, consumer, idempotency
│           ├── telemetry.py      # OpenTelemetry setup
│           └── metrics.py
├── schemas/                      # Event JSON Schemas (registered in Schema Registry)
├── services/
│   ├── identity/
│   ├── job/
│   ├── job_enrichment/
│   ├── candidate/
│   ├── application/
│   ├── scoring/
│   ├── notification/
│   ├── analytics/
│   ├── semantic_index/
│   ├── ai_assistant/
│   └── bff_web/                  # Backend for Frontend: API composition (Phase 12B)
├── infra/
│   ├── apisix/                   # Gateway: config.yaml, apisix.yaml (routes), plugins/ (Phase 4)
│   ├── prometheus/prometheus.yml
│   ├── grafana/dashboards/
│   └── postgres/init.sql         # One schema + user per service
├── loadtests/locustfile.py
└── tests/e2e/
```

Every service follows the same internal layout (created from the service template in Phase 1):

```
services/<name>/
├── Dockerfile
├── pyproject.toml
├── alembic.ini / alembic/        # Only if it uses PostgreSQL
├── app/
│   ├── main.py                   # FastAPI app, startup/shutdown
│   ├── config.py                 # Service settings
│   ├── api/                      # Routers (HTTP layer only)
│   ├── domain/                   # Business rules, no frameworks
│   ├── models/                   # SQLAlchemy / document models
│   ├── schemas/                  # Pydantic request/response models
│   ├── repositories/             # Database access
│   ├── services/                 # Use cases: orchestrate domain + repos
│   ├── events/                   # Producers / consumers
│   └── workflows/                # Temporal workflows / activities (if any)
└── tests/
```

**Why this layering?** Routers only handle HTTP. Domain code holds business rules and can be tested without a database. Repositories hide SQL. This separation is what lets you change one part without breaking others.

---

## Port map (local)

| Component | Port |
| --- | --- |
| Gateway (APISIX proxy; container port 9080) | 8000 |
| Identity | 8001 |
| Job | 8002 |
| Job Enrichment | 8003 |
| Candidate | 8004 |
| Application | 8005 |
| Scoring | 8006 |
| Notification | 8007 |
| Analytics | 8008 |
| Semantic Index | 8009 |
| AI Assistant | 8010 |
| BFF (web) | 8011 |
| Orchestrator (internal, design v2.1) | 8012 |
| PostgreSQL | 5432 |
| MongoDB | 27017 |
| Redis | 6379 |
| RabbitMQ / management UI | 5672 / 15672 |
| Kafka | 9092 |
| Schema Registry | 8081 |
| Kafka UI | 8085 |
| Temporal / Temporal UI | 7233 / 8088 |
| MinIO / console | 9000 / 9001 |
| Mailpit SMTP / UI | 1025 / 8025 |
| Qdrant | 6333 |
| Jaeger UI | 16686 |
| Prometheus | 9090 |
| Grafana | 3000 |

In Docker Compose, services reach each other by name (for example `http://identity:8001`), not `localhost`.

---

# Phase 0 — Preparation (half a day)

### Step 0.1 — Install tools
Install: Docker Desktop, Python 3.12, `uv`, Git, VS Code with the Python and Docker extensions, and Claude in VS Code. Optional: a database GUI (DBeaver or TablePlus) and an HTTP client (Bruno, Insomnia, or Postman).

**Done when:** `docker compose version`, `python3.12 --version`, `uv --version`, `git --version` all work.

### Step 0.2 — Learn the minimum concepts
Ask Claude to explain each of these with a tiny example. Spend 20–30 minutes on each; you will deepen them during the build.
- Python `async`/`await` and why FastAPI uses it
- FastAPI: routers, dependencies (`Depends`), Pydantic models
- SQLAlchemy 2.0 models and sessions; what a migration is (Alembic)
- Docker: image vs container, Dockerfile, volumes, Compose networks
- HTTP status codes: 200, 201, 202, 400, 401, 403, 404, 409, 422, 429, 500

### Step 0.3 — Create the repository and CLAUDE.md
Create the `smarthire/` folder, `git init`, a Python `.gitignore`, and a `CLAUDE.md` at the root. Claude in VS Code reads `CLAUDE.md` automatically, so every session starts with full project context.

Also copy this plan into the repository as `docs/implementation-plan.md` so Claude can read any step or schema directly.

Paste this into `CLAUDE.md` and update it as the project evolves:

```markdown
# SmartHire — project context for Claude

## What this is
Microservice backend for a recruitment platform. I am a beginner in backend
microservices and I am learning while building. Explain before coding, keep
changes small, and add comments on non-obvious lines.

## Stack
Python 3.12, FastAPI, uv, PostgreSQL (SQLAlchemy 2.0 async + Alembic),
MongoDB (Motor), Redis, Celery + RabbitMQ, Kafka + Schema Registry
(confluent-kafka), Temporal (temporalio), MinIO, Qdrant, LangGraph,
OpenTelemetry, Jaeger, Prometheus, Grafana, Docker Compose, pytest.

## Services
identity, job, job_enrichment, candidate, application, scoring, notification,
analytics, semantic_index, ai_assistant, bff_web. Gateway: Apache APISIX (config in infra/apisix).

## Architecture rules (never break these)
1. Database per service: a service never reads another service's tables.
2. Cross-service data comes only from that service's API or its events.
3. Every DB state change that others care about writes an outbox row in the
   same transaction. Never publish to Kafka directly from a request handler.
4. Every Kafka consumer and Celery task is idempotent (processed_events table).
5. Temporal for multi-step workflows that must complete or compensate;
   Kafka for side effects; Celery for fire-and-forget background tasks.
6. Routers handle HTTP only; business rules live in app/domain; DB access in
   app/repositories.
7. JWT (RS256) is verified at the gateway AND in each service. Services check
   role and ownership.
8. Shared code lives only in libs/smarthire_common.
9. Database schemas must match Appendix E of docs/implementation-plan.md:
   UUIDv7 public IDs, timestamptz, native ENUM types for fixed value sets (v2.2), explicit
   constraint names, rules enforced by constraints, indexes from queries.
10. The gateway (Apache APISIX) holds no business logic: routing, auth, revocation
   checks, rate limits, request IDs only. Data from several services is composed in
   bff_web or served from event-fed replicas, never joined in the gateway.

## Conventions
- Config via pydantic-settings and environment variables. No secrets in code.
- JSON structured logging with trace_id.
- Every service exposes /health/live, /health/ready, /metrics.
- Tests in services/<name>/tests, run with pytest.
```

**Commit:** `chore: initialize repository with CLAUDE.md`

---

# Phase 1 — Foundation: infrastructure, chassis, service template (1–2 days)

**Goal:** a running local infrastructure and a shared library that every service will reuse, so you write logging, config, DB, and health code once.

**Concepts to learn first:** Docker Compose networks and volumes; healthchecks; what a "microservice chassis" is (shared cross-cutting code); externalized configuration.

### Step 1.1 — Docker Compose with PostgreSQL and Redis
Start small: only Postgres and Redis. Add `infra/postgres/init.sql` that creates one **schema and one DB user per service** (identity, job, candidate, application, notification, analytics), each user allowed only on its own schema.

> **Prompt:** "Create a docker-compose.yml with PostgreSQL 16 and Redis 7, with named volumes and healthchecks. Add infra/postgres/init.sql that creates a schema and a dedicated user for each of: identity, job, candidate, application, notification, analytics. Each user should only have privileges on its own schema. Explain how this enforces database-per-service while using one Postgres container."

**Done when:** `docker compose up -d` shows both healthy; you can connect as `identity_user` and cannot create tables in the `job` schema.

**Check your understanding:** Why one schema per service instead of one shared schema? What happens to data when you run `docker compose down` vs `down -v`?

**Commit:** `infra: add postgres and redis with per-service schemas`

### Step 1.2 — Create the chassis library skeleton
Create `libs/smarthire_common` as an installable Python package.

> **Prompt:** "Create a Python package libs/smarthire_common with pyproject.toml (uv). Add modules: config.py (base pydantic-settings class with service_name, environment, log_level), logging.py (JSON structured logging with service name and a request_id field), errors.py (a base AppError with code and http_status, plus a FastAPI exception handler returning a consistent JSON error body). Keep each module small and explain each."

**Done when:** you can `uv pip install -e libs/smarthire_common` and import it in a Python shell.

**Commit:** `feat(common): add config, logging, and error handling`

### Step 1.3 — Add database helpers and health checks to the chassis
> **Prompt:** "Add to smarthire_common: db.py (async SQLAlchemy engine and session factory from a DATABASE_URL setting, a FastAPI dependency get_session that commits or rolls back), and health.py (a router with /health/live returning ok, and /health/ready that runs registered check functions such as a DB ping). Explain the difference between liveness and readiness."

Then add the database conventions from Appendix E.1–E.3:

> **Prompt:** "Read Appendix E.1–E.3 of docs/implementation-plan.md. Add to smarthire_common: a SQLAlchemy Base whose MetaData uses the naming convention from E.2, a TimestampMixin (created_at, updated_at as timestamptz), and a new_id() helper that returns a UUIDv7 (uuid6 package). Explain why UUIDv7 and why constraint names matter."

**Check your understanding:** Why does readiness check the DB but liveness doesn't? What does the session dependency do if your endpoint raises an exception? Why is UUIDv7 better than UUIDv4 for primary keys?

**Commit:** `feat(common): add async db session, base model conventions, and health endpoints`

### Step 1.4 — Create a service template
Create a minimal "hello" service in `services/_template/` with the standard layout, a Dockerfile, and a `main.py` that wires logging, error handler, and health router from the chassis. Every future service starts as a copy of this.

> **Prompt:** "Create services/_template using the layout in CLAUDE.md: a FastAPI app that uses smarthire_common for config, logging, error handling, and health routes; a Dockerfile (python:3.12-slim, uv, non-root user) that installs the shared library from libs/; and an Alembic setup that uses the service's own schema and version table. Explain each Dockerfile line."

**Done when:** the template runs in Compose and `curl localhost:<port>/health/ready` returns ok.

**Commit:** `feat: add service template`

### Step 1.5 — Add a Makefile
Shortcuts: `make up`, `make down`, `make logs s=identity`, `make migrate s=identity`, `make test s=identity`.

**Commit:** `chore: add Makefile shortcuts`

---

# Phase 2 — Identity Service (2 days)

**Goal:** users can register, log in, refresh, and log out. Identity issues RS256-signed JWTs and publishes its public keys.

> **Superseded in parts by Phase 14R (design v1.2).** Steps 2.2, 2.4, 2.7–2.9 below describe the original build (single `role` column, `recruiter_profiles`, refresh tokens in Postgres). The current design is roles as data, name and employer on `users`, and refresh sessions in Redis: see Phase 14R and Appendix E.4.

**Concepts to learn first:** password hashing (argon2/bcrypt); JWT structure (header, payload, signature); asymmetric keys (private signs, public verifies); access vs refresh tokens; JWKS; 401 vs 403.

### Step 2.1 — Scaffold the service
Copy the template to `services/identity`, rename, set port 8001, add to Compose, point it at the `identity` schema.

**Done when:** `/health/ready` is ok through Compose.

### Step 2.2 — User model and migration
Tables: `users` and `recruiter_profiles` exactly as in **Appendix E.4**.

> **Prompt:** "In the identity service, create SQLAlchemy models for users and recruiter_profiles exactly matching Appendix E.4 (including the lower(email) unique index, CHECK constraints, and token_version). Generate the Alembic migration and explain every constraint and index."

**Done when:** `make migrate s=identity` creates the tables in the identity schema.

**Commit:** `feat(identity): add user and recruiter profile models`

### Step 2.3 — Password hashing
> **Prompt:** "Add app/domain/passwords.py with hash_password and verify_password using argon2 (passlib or argon2-cffi). Write unit tests. Explain why we hash instead of encrypt, and what a salt is."

**Commit:** `feat(identity): add password hashing`

### Step 2.4 — Register endpoint
`POST /auth/register` with email, password, role, and (for recruiters) display_name and company. Validate input, reject duplicate email with 409, create the user (and recruiter profile) in one transaction, return 201 without the password hash.

> **Prompt:** "Implement POST /auth/register following the layering: Pydantic schemas, a repository for users, and a service function that creates the user and recruiter profile in one transaction. Duplicate email returns 409 via AppError. Do not return the password hash. Add tests."

**Done when:** you register a candidate and a recruiter with curl; a duplicate email returns 409.

**Commit:** `feat(identity): add registration`

### Step 2.5 — RSA keys and JWT creation
Generate an RSA key pair for local development (store the private key path or PEM in env, never commit it). Create a `kid` for the key.

> **Prompt:** "Add app/domain/tokens.py that creates RS256 access tokens with claims sub, role, iss, aud, iat, exp (15 minutes), and jti, signed with a private key loaded from settings, with kid in the header. Add a script to generate a dev key pair. Explain each claim."

**Check your understanding:** Why RS256 and not HS256? Why is the payload not secret? What does `kid` let us do?

**Commit:** `feat(identity): add RS256 access token creation`

### Step 2.6 — JWKS endpoint
`GET /.well-known/jwks.json` returns the public key(s) in JWK format.

**Done when:** you can paste a token into jwt.io with the public key and see "signature verified".

**Commit:** `feat(identity): expose JWKS`

### Step 2.7 — Login with refresh tokens
- Table `refresh_tokens` exactly as in **Appendix E.4**.
- `POST /auth/login`: verify password, return access token in the body and set refresh token as an httpOnly, Secure, SameSite cookie. Store only the hash of the refresh token.

> **Prompt:** "Implement login with refresh tokens: create a refresh_tokens table, generate a random refresh token, store its SHA-256 hash with a family_id, return the access token in JSON and the refresh token in an httpOnly cookie. Wrong credentials return 401 with a generic message. Explain why we store a hash and why the message is generic."

**Commit:** `feat(identity): add login with refresh tokens`

### Step 2.8 — Refresh with rotation and reuse detection
`POST /auth/refresh`: look up by hash; if valid, mark used, issue new access + refresh tokens (same family). If a **used** token is presented again, revoke the entire family.

**Done when:** refreshing twice with the same old cookie revokes the session and forces login.

**Commit:** `feat(identity): add refresh token rotation and reuse detection`

### Step 2.9 — Logout and immediate revocation
- `POST /auth/logout`: revoke the refresh token, clear the cookie.
- `POST /auth/logout-all`: revoke all refresh tokens for the user.
- Admin endpoint `POST /auth/revoke/{jti}`: put the jti in Redis `denylist:{jti}` with TTL equal to the token's remaining lifetime.

**Check your understanding:** After normal logout, why does the old access token still work for a few minutes, and why is that acceptable?

**Commit:** `feat(identity): add logout, logout-all, and token denylist`

### Step 2.10 — Current user endpoint and rate limiting on login
- `GET /users/me` returns the caller's profile (verify the token locally for now).
- Limit failed login attempts per email and IP using Redis counters.

**Commit:** `feat(identity): add /users/me and login rate limiting`

### Step 2.11 — Tests
Unit tests for passwords and tokens; component tests for register, login, refresh, logout using a test database (Testcontainers or a dedicated test schema).

**Done when:** `make test s=identity` passes.

**Commit:** `test(identity): add component tests`

---

# Phase 3 — Shared auth in the chassis (half a day)

**Goal:** every service can verify JWTs and enforce roles and ownership with two lines of code.

### Step 3.1 — JWKS client and token verification
> **Prompt:** "Add smarthire_common/auth.py: a JWKS client that fetches and caches public keys from the identity service (refresh every 10 minutes and on unknown kid), a verify_token function that checks signature, exp, iss, aud, and a Redis denylist lookup on jti. Add FastAPI dependencies: get_current_user returning a CurrentUser(user_id, role), and require_role(*roles). Explain each check and the 401 vs 403 difference."

### Step 3.2 — Ownership helper pattern
Document a simple pattern: services load the resource and compare its owner field to `current_user.user_id`, raising 403 if different. Add a helper `ensure_owner(resource_owner_id, current_user)`.

**Done when:** Identity's `/users/me` uses the shared dependency, and a tampered token returns 401.

**Commit:** `feat(common): add JWT verification and role dependencies`

---

# Phase 4 — API Gateway with Apache APISIX (1–1.5 days)

**Goal:** a single, prebuilt entry point that routes requests, verifies tokens, blocks revoked tokens, rate-limits, adds request IDs, and streams responses. No business logic and no data composition in the gateway (composition is the BFF's job, Phase 12B).

**Design note (revision 2):** we use a production gateway instead of writing one. Apache APISIX was chosen over Kong OSS (its JWT plugin can't fetch JWKS, so key rotation is manual), Traefik (no built-in JWT verification) and Envoy (powerful but heavy to configure). See Appendix F.4. APISIX runs in **standalone mode**: routes live in a YAML file in git, no etcd.

**Concepts to learn first:** reverse proxy; edge concerns vs business logic; hop-by-hop headers and `X-Forwarded-*`; 502 vs 504; JWKS and key rotation; fail-closed; token bucket / fixed-window rate limiting; why gateway readiness must not depend on upstream services.

### Step 4.1 — Spike: APISIX in Compose
Run APISIX (pinned version) in standalone mode with one route to Identity. Prove the features this phase relies on, on the pinned version, before building on them: `proxy-rewrite`, `request-id`, `openid-connect` with `bearer_only` + `use_jwks`, `limit-count` with `policy: redis`, SSE pass-through.

> **Prompt:** "Add Apache APISIX (pinned version, standalone mode) to docker-compose with config in infra/apisix/ (config.yaml + apisix.yaml). Expose it on host port 8000. Add one route /api/identity/* -> identity:8001 with proxy-rewrite stripping the prefix. Explain standalone vs etcd mode and how APISIX reloads the YAML."

**Done when:** `curl localhost:8000/api/identity/.well-known/jwks.json` returns Identity's keys through APISIX.

### Step 4.2 — Routes, request IDs, forwarding headers, timeouts
- Route table (same rewriting rules as before):

| Public prefix | Upstream | Path sent upstream |
| --- | --- | --- |
| `/api/identity/*` | identity:8001 | strip `/api/identity` |
| `/api/jobs/*` | job:8002 | strip `/api` |
| `/api/candidates/*` | candidate:8004 | strip `/api` |
| `/api/applications/*` | application:8005 | strip `/api` |
| `/api/analytics/*` | analytics:8008 | strip `/api` |
| `/api/assistant/*` | ai_assistant:8010 | strip `/api` |
| `/api/bff/*` | bff_web:8011 | strip `/api` (Phase 12B) |

- `request-id` plugin: reuse the client's `X-Request-ID` or generate one; forward it upstream (services log it).
- Upstream timeouts (connect 2 s, read 30 s); APISIX returns 502 when a service is unreachable and 504 when it is too slow.
- Identity: `REFRESH_COOKIE_PATH=/api/identity/auth`; read the client IP for login rate limiting from `X-Forwarded-For` **only when the request comes from the gateway's network** (trusted proxy), otherwise the header is forgeable.

**Done when:** register/login/refresh work through `localhost:8000/api/identity/...`; the same request ID appears in APISIX and Identity logs; Identity's login limiter sees the real client IP; `/api/jobs/...` returns 502 (no Job service yet).

### Step 4.3 — Authentication and revocation at the edge
- Identity adds a minimal OIDC discovery document `GET /.well-known/openid-configuration` (`issuer`, `jwks_uri`) so APISIX can find the keys.
- `openid-connect` plugin on protected routes: `bearer_only: true`, `use_jwks: true`, issuer/audience pinned. Public routes (register, login, refresh, logout, JWKS, discovery) have no auth plugin.
- **Revocation at the edge (Appendix F.3):** a small custom APISIX plugin (`infra/apisix/plugins/smarthire-denylist.lua`) checks Redis after signature verification:
  - `denylist:{jti}` (single token revoked by an admin), and
  - `revoked_before:{user_id}` (user suspended or "logout everywhere": tokens issued at or before this second are rejected; `iat` has 1-second resolution).
  - Redis unavailable → **503** (fail closed), never let an unchecked token through.
- Identity writes `revoked_before:{user_id}` (TTL = access-token lifetime) on logout-all and when an admin suspends a user. The chassis `verify_token` checks the same key, so services keep enforcing it too (rule 7: defence in depth).

> **Prompt:** "Configure APISIX openid-connect (bearer_only, use_jwks) against Identity's discovery document, and write a minimal Lua plugin that rejects tokens whose jti is in Redis `denylist:{jti}` or whose iat is before `revoked_before:{user_id}`, returning 503 if Redis is unreachable. Explain where in the request lifecycle (phase) the plugin runs and why it must run after JWT verification."

**Done when:** no token → 401 at the gateway; tampered token → 401; an admin revokes a jti → the next request is 401 **at the gateway** (Identity never sees it); admin suspends a user → all their tokens are rejected immediately; Redis stopped → 503.

**Check your understanding:** Why check the denylist at the gateway if services check it too? Why does `revoked_before` only need a TTL of 15 minutes?

### Step 4.4 — Rate limiting
`limit-count` with `policy: redis` so all APISIX instances share counters. Per user (JWT `sub`) on protected routes, per IP on public routes, stricter on `/api/identity/auth/login`. Return 429 with `Retry-After` (limit-count only sends `X-RateLimit-Reset`, so a small global plugin copies it, rounded up). If Redis is down, rate limiting degrades (`allow_degradation`) while revocation still fails closed.

**Done when:** hammering an endpoint returns 429; two APISIX replicas share the same limit.

### Step 4.5 — Streaming pass-through
Make sure Server-Sent Events on `/api/assistant/*` stream through unbuffered (needed in Phase 16). Verified on APISIX 3.19.0: no extra configuration needed; the upstream read timeout is raised to 300 s for long answers.

**Done when:** a test SSE endpoint streams events through APISIX one by one, not all at the end.

### Step 4.6 — Gateway observability hooks
Enable the APISIX `prometheus` plugin (scraped in Phase 13) and leave `opentelemetry` ready to point at Jaeger in Phase 13.

**Check your understanding:** Why must the gateway's readiness not depend on Identity? Why is joining data from several services not the gateway's job?

**Commit:** `feat(gateway): add APISIX gateway with JWT, revocation, rate limiting, request IDs`

---

# Phase 5 — Job Service (1–1.5 days)

**Goal:** recruiters manage jobs and hiring stages; the Job aggregate enforces its lifecycle rules.

**Concepts to learn first:** aggregates and invariants; state machines; optimistic versioning.

### Step 5.1 — Scaffold and models
Tables: `jobs` and `job_stages` exactly as in **Appendix E.5**.

> **Prompt:** "Scaffold services/job from the template. Create models for jobs and job_stages exactly matching Appendix E.5, including the partial index on READY jobs and the unique stage constraints. Generate the migration and explain why skills are jsonb but stages are a table."

**Commit:** `feat(job): add job and stage models`

### Step 5.2 — Domain state machine
> **Prompt:** "Create app/domain/job.py with pure functions or a class that enforces allowed status transitions (DRAFT→PROCESSING, PROCESSING→READY/FAILED, FAILED→PROCESSING, READY→PROCESSING on update, READY→CLOSED). Invalid transitions raise a domain error. Unit-test every transition without a database."

**Check your understanding:** Why put this logic in the domain layer instead of the router?

**Commit:** `feat(job): add job lifecycle state machine`

### Step 5.3 — CRUD endpoints
- `POST /jobs` (RECRUITER only) creates a DRAFT with stages.
- `GET /jobs` (public: only READY jobs; recruiters: their own jobs in any status), with pagination and filters.
- `GET /jobs/{id}`, `PUT /jobs/{id}` (owner only). Use optimistic locking: the client sends the `version` it read; `UPDATE … WHERE id = :id AND version = :expected`; 0 rows updated returns 409. Editing a READY job increments `version`.
- `POST /jobs/{id}/close` (owner only).

**Done when:** a recruiter can create and edit jobs; another recruiter gets 403; a candidate gets 403 on create.

**Commit:** `feat(job): add job CRUD with ownership checks`

### Step 5.4 — Publish endpoint (temporary version)
`POST /jobs/{id}/publish` sets status PROCESSING and returns 202. For now, leave it at PROCESSING; Phase 9 adds the workflow that completes it.

**Commit:** `feat(job): add publish endpoint stub`

---

# Phase 6 — Candidate Service (1 day)

**Goal:** candidates manage profiles and upload resumes.

### Step 6.1 — Scaffold, MinIO, and models
Add MinIO to Compose with a `resumes` bucket. Tables: `candidates` and `resumes` exactly as in **Appendix E.6**, including the partial unique index that allows only one active resume per candidate.

**Commit:** `feat(candidate): add models and MinIO`

### Step 6.2 — Profile endpoints
`GET /candidates/me`, `PUT /candidates/me` (CANDIDATE only, own profile). Recruiters can `GET /candidates/{id}` only through the application flow later (for now, allow recruiters read access and note it as a rule to tighten).

**Commit:** `feat(candidate): add profile endpoints`

### Step 6.3 — Resume upload
`POST /candidates/me/resumes` accepts PDF or DOCX (size limit, content type check), stores the file in MinIO with a private key, creates a resume row, marks it active, deactivates older ones. Return 202 with status UPLOADED. Parsing comes in Phase 10.

> **Prompt:** "Implement resume upload: validate file type and size, upload to MinIO with boto3 or the minio client under resumes/{candidate_id}/{uuid}, create the resume row, set it active and deactivate previous ones in one transaction. Explain why we never expose public bucket URLs."

**Done when:** an uploaded file appears in the MinIO console and the resume row exists.

**Commit:** `feat(candidate): add resume upload`

> **Temporary note:** right now a candidate profile must be created manually. Phase 7 creates it automatically from the `UserRegistered` event.

---

# Phase 7 — Kafka, Schema Registry, and the Transactional Outbox (2 days)

**Goal:** reliable event publishing and idempotent consumption, built once in the chassis and reused everywhere. This is the heart of the event-driven design.

**Concepts to learn first:** topics, partitions, keys, consumer groups, offsets; at-least-once delivery; the dual-write problem; transactional outbox; idempotent consumers; schema compatibility.

### Step 7.1 — Add Kafka, Schema Registry, and Kafka UI
Kafka in KRaft mode (no ZooKeeper), Confluent Schema Registry, and Kafka UI for browsing topics.

**Done when:** Kafka UI shows the cluster; you can create a test topic.

**Commit:** `infra: add kafka, schema registry, kafka ui`

### Step 7.2 — Event envelope and schemas
Define a standard envelope: `event_id`, `event_type`, `schema_version`, `occurred_at`, `producer`, `trace_context`, `payload`. Write JSON Schemas in `schemas/` for: `UserRegistered`, `JobReady`, `JobUpdated`, `JobClosed`, `JobPublishFailed`, `ResumeUploaded`, `ResumeParsed`, `ApplicationSubmitted`, `ApplicationStageChanged`, `ApplicationDecisionMade`, `CandidateScored`, `AssistantQueryCompleted`.

> **Prompt:** "Create the event envelope as a Pydantic model in smarthire_common and JSON Schema files for these events. Add a script that registers them in Schema Registry with BACKWARD compatibility. Explain what BACKWARD compatibility allows and forbids."

**Commit:** `feat(events): add envelope and event schemas`

### Step 7.3 — Outbox table and writer
> **Prompt:** "Add smarthire_common/outbox.py: a SQLAlchemy mixin or function that creates the outbox table exactly as in Appendix E.10 (including the partial index on unpublished rows) in each service's schema, and a function add_outbox_event(session, topic, key, event) that inserts a row using the caller's session so it commits in the same transaction. Explain the dual-write problem this solves."

### Step 7.4 — Polling publisher (outbox relay)
> **Prompt:** "Add an outbox relay to smarthire_common: a background asyncio task that every 200 ms selects unpublished rows with FOR UPDATE SKIP LOCKED in batches, publishes them to Kafka with confluent-kafka (key = aggregate id, JSON Schema serializer), waits for delivery confirmation, then sets published_at. Explain SKIP LOCKED and why delivery is at-least-once."

**Check your understanding:** What happens if the relay crashes after publishing but before marking `published_at`? Why is that acceptable?

### Step 7.5 — Idempotent consumer base
> **Prompt:** "Add the processed_events table from Appendix E.10 and smarthire_common/kafka.py with a consumer runner: subscribes to topics with a consumer group, deserializes the envelope, opens a DB transaction, inserts (consumer_name, event_id) into processed_events (skip if it already exists), calls the handler with the same session, commits, then commits the Kafka offset. On handler failure, retry with backoff N times, then send to <topic>.dlq with the error. Explain why the offset is committed after the DB commit."

**Commit:** `feat(common): add outbox, relay, and idempotent consumer`

### Step 7.6 — First end-to-end event: UserRegistered → candidate profile
- Identity writes `UserRegistered` to its outbox in the register transaction.
- Candidate runs a consumer that creates an empty profile when `role == CANDIDATE`.

**Done when:** registering a candidate automatically creates a Candidate profile; replaying the same event (reset offsets in Kafka UI) does **not** create a duplicate.

**Break it:** stop Kafka, register a user, start Kafka again. The event should still arrive (it waited in the outbox).

**Commit:** `feat: publish UserRegistered and create candidate profiles from events`

### Step 7.7 — Job events
Job Service writes `JobUpdated` and `JobClosed` to its outbox. (`JobReady` is added with the workflow in Phase 9.)

**Commit:** `feat(job): publish job events via outbox`

---

# Phase 8 — Application Service (2 days)

**Goal:** candidates apply with all rules enforced in one transaction; recruiters manage the pipeline. This is the core subdomain, so take your time.

**Concepts to learn first:** self-contained service; local replicas from events (CQRS); unique constraints; `SELECT … FOR UPDATE`; idempotency keys.

### Step 8.1 — Scaffold and models
Tables exactly as in **Appendix E.7**: `job_replica`, `applications`, `application_stage_history`, `application_notes`, `application_quotas`, `audit_entries`, plus `outbox` and `processed_events` from E.10.

> **Prompt:** "Create the application service models exactly matching Appendix E.7. Before writing code, explain: why the quota table exists instead of counting rows, what the unique constraint protects against, why job_id has a foreign key to job_replica, and which query each index serves."

**Commit:** `feat(application): add models`

### Step 8.2 — Job replica consumer
Consume `JobReady`, `JobUpdated`, `JobClosed` and upsert `job_replica`, applying only newer versions with the `source_version` guard from Appendix E.7.

**Done when:** publishing or closing a job (simulated by producing an event) updates the replica.

**Commit:** `feat(application): maintain job replica from events`

### Step 8.3 — Submit application
`POST /applications` with an `Idempotency-Key` header. Follow the "Inside the apply endpoint" diagram exactly:
1. Idempotency key seen in Redis? Return the cached response.
2. Role must be CANDIDATE.
3. Job in replica, READY, before deadline; else 422.
4. Eligibility rules pass; else 422.
5. One transaction: lock quota row FOR UPDATE, check limit, insert application, insert history (SUBMITTED), increment quota, add `ApplicationSubmitted` to outbox, commit.
6. Unique violation returns 409.
7. Cache the response under the idempotency key; return 202.

> **Prompt:** "Implement POST /applications exactly following these 7 steps. Put eligibility and quota rules in app/domain, database access in repositories, and orchestration in a service function. Explain how each step prevents a specific failure."

**Done when:** applying twice with the same key returns the same response; applying twice with different keys returns 409; exceeding the limit returns 422.

**Break it:** fire 20 concurrent applies for the same candidate with Locust or a small asyncio script. The quota must never be exceeded.

**Commit:** `feat(application): add application submission with all rules`

### Step 8.4 — Candidate and recruiter views
- `GET /applications/me` (candidate: own applications).
- `GET /jobs/{job_id}/applications` (recruiter: only if they own the job, checked through `job_replica.recruiter_id`), with filters by stage and sorting by score.
- `GET /applications/{id}` (candidate owner or job owner).

**Commit:** `feat(application): add candidate and recruiter views`

### Step 8.5 — Stage changes, notes, decisions, withdrawal
- `PATCH /applications/{id}/stage` (recruiter owner): validate the transition against the job's stages, write history, add `ApplicationStageChanged` to outbox.
- `POST /applications/{id}/notes`.
- `POST /applications/{id}/decision` (HIRED / REJECTED): final, writes `ApplicationDecisionMade`, decrements quota.
- `POST /applications/{id}/withdraw` (candidate): decrements quota.
- Write audit entries for notes, stage changes, and decisions.

**Commit:** `feat(application): add stage changes, notes, decisions, withdrawal`

---

# Phase 9 — Temporal, Job Enrichment, and the Job Publishing workflow (2 days)

**Goal:** publishing a job runs a durable saga: extraction → breakdown → structured storage → READY, with retries and compensation.

**Concepts to learn first:** Temporal workflows vs activities; determinism (why workflows cannot call the network or use random/time directly); task queues; retry policies; compensation; workflow IDs.

### Step 9.1 — Add Temporal and MongoDB
Add Temporal server (with its own Postgres database or the auto-setup image), Temporal UI, and MongoDB.

**Done when:** Temporal UI opens at port 8088.

**Commit:** `infra: add temporal and mongodb`

### Step 9.2 — Temporal hello world
Before touching SmartHire, ask Claude for a tiny workflow with two activities and run it. Watch it in the Temporal UI. Kill the worker mid-run, restart it, and watch it resume.

> **Prompt:** "Show me a minimal temporalio example: one workflow calling two activities with a retry policy, a worker, and a starter script. Then explain determinism rules and what replay means."

### Step 9.3 — Job Enrichment Service
Scaffold `services/job_enrichment` (MongoDB, no Postgres). Implement activities on task queue `enrichment-tq`:
- `extract_skills(job_id, version, description, required_skills)`: rule-based extraction with a skills dictionary plus keyword extraction (for example YAKE).
- `breakdown_jd(description)`: split into requirements, responsibilities, benefits (heading and keyword based).
- `store_structured_job(job_id, version, data)`: upsert into the `structured_jobs` collection from **Appendix E.11** (deterministic `_id` = `job_id:version`).
- `delete_structured_job(job_id, version)`: compensation.
- Read API: `GET /jobs/{id}/structured`, `GET /search/jobs?q=` (Mongo text index).

> **Prompt:** "Create the job_enrichment service with a Temporal worker on enrichment-tq exposing these four activities, and the read API. Activities must be idempotent upserts. Explain why idempotency matters for activities."

**Commit:** `feat(enrichment): add enrichment activities and read API`

### Step 9.4 — Job Publishing workflow in the Job Service
- Workflow `JobPublishingWorkflow(job_id, version)` on `job-tq`.
- Steps: `set_processing` → `extract_skills` → `breakdown_jd` → `store_structured_job` → `mark_ready` (which writes `JobReady` to the outbox).
- Retry policy per activity (e.g., 5 attempts, exponential backoff).
- On final failure: run compensations in reverse (`delete_structured_job`), then `mark_failed` (writes `JobPublishFailed`).
- Workflow ID: `publish-{job_id}-{version}`.

### Step 9.5 — Start the workflow reliably
Change `POST /jobs/{id}/publish` to: set PROCESSING and write a `JobPublishRequested` outbox row in one transaction. A small internal consumer (or the relay hook) starts the workflow with the deterministic ID; a duplicate start is rejected by Temporal and safely ignored.

**Done when:** publishing a job ends in READY with a structured document in Mongo and `JobReady` in Kafka; the Application replica updates.

**Break it:** stop the enrichment service, publish a job, watch retries in the Temporal UI, then let retries run out and confirm the job is FAILED and the structured document is removed. Start enrichment again and re-publish.

**Commit:** `feat(job): add job publishing saga with compensation`

---

# Phase 10 — Resume parsing, Scoring, and the Application workflow (1.5 days)

**Goal:** resumes are parsed in the background; every application is scored and advanced by a durable workflow.

**Concepts to learn first:** Celery tasks, `acks_late`, retries; Temporal signals; when to use Celery vs Temporal.

### Step 10.1 — Add RabbitMQ and Celery to the Candidate Service
Add RabbitMQ to Compose. Create a Celery app in the Candidate Service and a worker container.

### Step 10.2 — Resume parsing task
On upload, enqueue `parse_resume(resume_id)`:
- Download from MinIO, extract text (pypdf / python-docx).
- Extract skills (reuse the same skills dictionary approach), experience years, education keywords.
- Save `parsed_data`, set status PARSED, add `ResumeParsed` to the outbox.
- Idempotent: if already PARSED, do nothing. Use `acks_late=True` and autoretry with backoff.

**Done when:** uploading a resume leads to PARSED status and a `ResumeParsed` event.

**Check your understanding:** Why is parsing a Celery task and not a Temporal activity?

**Commit:** `feat(candidate): add background resume parsing`

### Step 10.3 — Scoring Service
Scaffold `services/scoring` (MongoDB). Temporal worker on `scoring-tq` with activity `score_application(application_id, candidate_id, job_id)`:
- Fetch the candidate's parsed resume (Candidate API) and the structured job (Enrichment API).
- If the resume isn't parsed yet, raise a retryable error.
- Score = weighted skills overlap (required vs candidate skills) plus experience match. Store a breakdown (matched skills, missing skills) for later explanations.
- Add `CandidateScored` to the outbox (Mongo-based outbox collection, same pattern).
- Store in the `scores` collection from **Appendix E.11** (`_id` = application_id).
- Read API: `GET /scores/{application_id}`.

**Commit:** `feat(scoring): add rule-based scoring activity`

### Step 10.4 — Application workflow
In the Application Service, `ApplicationWorkflow(application_id)` on `application-tq`:
1. `init_stages` (local activity in Application).
2. `score_application` (on `scoring-tq`), with retry policy and an overall timeout; on timeout mark score `PENDING_MANUAL`.
3. `record_score_and_advance`: save score, move to SCREENING, write history and `ApplicationStageChanged` to the outbox.
- Signals: `withdraw` and `job_closed` stop further steps.
- Start it from `ApplicationSubmitted` with workflow ID `app-{application_id}`.

**Done when:** a new application reaches SCREENING with a score visible on the recruiter view.

**Break it:** stop the Scoring Service, apply, then start it again. The workflow resumes and completes.

**Commit:** `feat(application): add application processing workflow`

### Step 10.5 — Close-job propagation
When `JobClosed` arrives, the Application Service updates the replica, marks open SUBMITTED applications CLOSED, and signals their running workflows.

**Commit:** `feat(application): handle job closure`

---

# Phase 11 — Notification Service (half to 1 day)

**Goal:** emails are sent reliably, never twice, and an email outage never affects hiring flows.

### Step 11.1 — Scaffold with Celery and Mailpit
Add Mailpit to Compose. Tables: `notification_templates` and `notification_log` exactly as in **Appendix E.8**.

### Step 11.2 — Event consumers → Celery tasks
Consume `ApplicationSubmitted` ("Application received"), `ApplicationStageChanged` ("Your application moved to …"), `ApplicationDecisionMade`, `JobReady` / `JobPublishFailed` (to the recruiter). The consumer creates a log row with a deterministic `notification_key` (for example `event_id + template`) and enqueues `send_email(notification_id)`.

### Step 11.3 — Sending with retries and a circuit breaker
`send_email` checks the log (skip if SENT), renders the template, sends via SMTP, updates status. Autoretry with backoff. Wrap SMTP in a circuit breaker (`pybreaker`).

> **Note:** emails need recipient addresses. Include the candidate email in the relevant event payloads, or have the Notification Service fetch contact info from Identity using a service token. Ask Claude to explain the tradeoff and choose one.

**Done when:** emails appear in Mailpit; replaying events doesn't send duplicates; stopping Mailpit queues retries without affecting applications.

**Commit:** `feat(notification): add idempotent email notifications`

---

# Phase 12 — Analytics Service (1 day)

**Goal:** all 9 metrics served from a read model built purely from events (CQRS).

### Step 12.1 — Projection tables
Create the projection tables from **Appendix E.9** (`metric_counters`, `applications_daily`, `job_application_counts`, `candidate_application_counts`, `application_timeline`, `failures_daily`, `ai_usage_daily`). All updates are upserts in the same transaction as the `processed_events` insert.

### Step 12.2 — Consumers per event
Subscribe to `identity.users`, `jobs.lifecycle`, `applications.lifecycle`, `scoring.results`, and a `system.failures` topic (Phase 13). Each handler updates projections idempotently (processed_events).

### Step 12.3 — Metrics API
| Metric | Source |
| --- | --- |
| Total Candidates / Recruiters | UserRegistered by role |
| Total Jobs Published | JobReady (first version only) |
| New Applications Over Time | applications_daily |
| Application-to-Interview Rate | applications reaching an interview stage / total |
| Average Time to Hire | hired_at − submitted_at |
| Most Applied Jobs | job_application_counts top N |
| Average Applications per Candidate | total applications / distinct candidates |
| Failed Workflows / System Errors | system.failures events |

Cache hot metrics in Redis for a few seconds.

### Step 12.4 — Rebuild capability
Add an admin command that resets the projections and replays topics from the beginning. This proves the read model can always be rebuilt from events.

**Done when:** metrics match what you created manually; a full rebuild produces identical numbers.

**Commit:** `feat(analytics): add event-driven metrics`

---

# Phase 12B — Backend for Frontend: API composition (1 day)

**Goal:** screens that need data from several services get it in one call, without putting business logic in the gateway and without breaking database-per-service. See Appendix F.1.

**Concepts to learn first:** API composition vs CQRS replicas; BFF pattern; fan-out with timeouts; partial responses and graceful degradation.

### Step 12B.1 — Scaffold `services/bff_web`
From the template, port 8011, **no database** (optionally a short Redis cache). Route `/api/bff/*` through APISIX (Phase 4.2 table).

### Step 12B.2 — Composed endpoints
Only for screens that replicas don't already serve:
- `GET /bff/applications/{id}` (recruiter or the candidate): application (Application) + candidate profile (Candidate) + score breakdown (Scoring) + a short-lived resume download link (Candidate).
- `GET /bff/recruiter/dashboard`: the recruiter's jobs (Job) + application counts per stage (Application) + headline metrics (Analytics).

Rules:
- Forward the **user's token** to every service: each service still checks role and ownership (rule 7). The BFF adds no permissions of its own.
- Call services **in parallel** with per-call timeouts and circuit breakers.
- **Partial responses:** if a non-essential call fails (e.g. Scoring), return the rest with `"score": null` and a `degraded` list, instead of failing the whole page.
- No business rules: the BFF only fetches and shapes.

> **Prompt:** "Implement GET /bff/applications/{id} in services/bff_web: call Application, Candidate and Scoring in parallel with httpx (forwarding the caller's Authorization header), each with a timeout and circuit breaker, and return a composed response that marks failed optional parts as degraded. Explain why this lives in a BFF and not in the gateway."

**Done when:** one call returns the composed application view; stopping Scoring returns the view with `score: null` and `degraded: ["score"]`; a recruiter who doesn't own the job gets 403 (from Application, passed through).

**Check your understanding:** When would you choose a replica (CQRS) over a BFF call? What breaks if the BFF used its own service token instead of the user's?

**Commit:** `feat(bff): add web BFF with composed application and dashboard views`

---

# Phase 13 — Observability (1.5 days)

**Goal:** you can follow one application from the HTTP request to the email in a single trace, and see the health of every workflow on a dashboard.

**Concepts to learn first:** traces, spans, context propagation; metric types (counter, gauge, histogram); RED metrics (rate, errors, duration).

### Step 13.1 — Add Jaeger, Prometheus, Grafana
Add containers and `infra/prometheus/prometheus.yml` scraping every service's `/metrics`.

### Step 13.2 — OpenTelemetry in the chassis
> **Prompt:** "Add smarthire_common/telemetry.py: configure OpenTelemetry tracing with an OTLP exporter to Jaeger, auto-instrument FastAPI, httpx, SQLAlchemy, Redis, and pymongo; add trace_id to every log line. Call it from each service's startup."

### Step 13.3 — Propagate context through async boundaries
- **Kafka:** inject trace context into message headers on publish (outbox stores it); extract on consume.
- **Celery:** pass context in task headers.
- **Temporal:** add the Temporal OpenTelemetry interceptor to clients and workers.

**Done when:** in Jaeger, one trace shows gateway (APISIX) → application → outbox relay → Kafka → notification → Celery → SMTP, and the workflow activities.

### Step 13.4 — Metrics
In the chassis: HTTP request count, latency histogram, error count. Domain metrics: workflows started/completed/failed (by type), outbox backlog, consumer lag, DLQ size, Celery queue depth, applications submitted.

### Step 13.5 — Failures topic
Workflow failure handlers and DLQ writers publish a `SystemFailure` event to `system.failures` (consumed by Analytics).

### Step 13.6 — Grafana dashboards
Create dashboards: Service overview (RED per service), Workflows (started/failed, durations), Messaging (lag, DLQ, outbox backlog), Business (applications per minute). Export them as JSON into `infra/grafana/dashboards/`.

### Step 13.7 — Gateway telemetry
APISIX `prometheus` plugin scraped by Prometheus (requests, latency, status codes per route); `opentelemetry` plugin exporting spans to Jaeger so every trace starts at the gateway.

### Step 13.8 — Observing Kafka vs Temporal (see Appendix F.2)
- **Temporal (orchestration):** answer "where is this business process stuck?" in the Temporal UI by workflow ID (`publish-{job_id}-{version}`, `app-{application_id}`). Metrics: workflows started/completed/failed per type, activity retries, schedule-to-start latency (are workers keeping up?), workflow duration. Alert on failed workflows and rising schedule-to-start latency.
- **Kafka (choreography):** no central view, so rely on: consumer lag per group, DLQ size, outbox backlog, events/s per topic, and traces that follow `event_id` + trace context in headers. Alert on lag growth, any DLQ message, outbox backlog older than N seconds.
- Dashboard "Async processing": one row per workflow type, one row per consumer group.

**Done when:** you can show, for one application, its Temporal history AND the Kafka events it produced, linked by one trace ID.

**Commit:** `feat(observability): add tracing, metrics, and dashboards`

---

# Phase 14 — Reliability hardening and load testing (1 day)

**Goal:** prove the system survives a hiring spike and partial failures.

### Step 14.1 — Review every failure path
Ask Claude: *"List every place in the code where a network call happens. For each, show the timeout, retry policy, and what happens on final failure."* Fix any gaps.

### Step 14.2 — Circuit breakers on synchronous calls
Apply breakers to BFF → service calls (API composition, Phase 12B) and to the AI Assistant's tool calls; configure APISIX upstream timeouts and passive health checks.

### Step 14.3 — Backpressure settings
Tune: APISIX rate limits, Celery prefetch (1–4), Kafka consumer `max.poll.records`, Temporal worker `max_concurrent_activities`, DB pool sizes per service.

### Step 14.3b — Data retention jobs
Implement the scheduled maintenance jobs from **Appendix E.14** (outbox, processed_events, refresh tokens, notification log cleanup).

**Commit:** `feat: add data retention jobs`

### Step 14.4 — Load test with Locust
Script: register many candidates, publish a few jobs, then 500–2000 concurrent users applying. Watch Grafana.

**Done when:** no lost applications (DB count equals successful 202s), no duplicates, all workflows eventually complete, error rate stays near zero apart from expected 429s.

### Step 14.5 — Chaos checks
During the load test, stop and restart one at a time: Kafka, Scoring, Notification, a Temporal worker. Verify everything converges after recovery.

**Commit:** `test: add load tests and reliability fixes`

### Step 14.6 — Part A checkpoint
Write `docs/part-a-checkpoint.md`: what works, how you tested it, screenshots of Jaeger and Grafana. Tag the commit `v0.1-core`.

---

# Phase 14R — Review 1 design changes (design v1.1 + v1.2)

**Goal:** bring the code to the design in `docs/architecture.html` (version 1.2): roles as data, name and employer on the user, the new Identity events, and refresh sessions in Redis. Rationale: Appendix F.6 and F.7. Schemas: E.4, E.6, E.13.

Migrations follow expand -> migrate -> contract: add and backfill first, switch the code, then drop. Identity can't read Candidate's schema (rule 1), so existing users' `full_name` is backfilled from `recruiter_profiles.display_name`, else from the email's local part (dev data; users fix it with `PATCH /users/me`).

### Step R1 — Identity schema, expand
Migration: `roles` (seeded), `user_roles` (backfilled from `users.role`), `users.full_name` and `current_company` (backfilled from `recruiter_profiles`). Nothing is dropped yet.
**Done when:** migration up/down/up passes; every existing user has a `user_roles` row and a non-empty `full_name`.

### Step R2 — Chassis auth with a roles array
JWT claims `roles` (array) and `name`; `CurrentUser.roles`; `require_role(...)` passes when the user holds any of the listed roles; `TokenFactory` issues `roles`.
**Done when:** chassis tests pass; every service's suite passes against the new helpers.

### Step R3 — Identity: roles, profile, events
Register with `roles` + `full_name` (+ optional `current_company`); tokens with `roles` + `name`; `GET`/`PATCH /users/me`; `POST /users/me/roles` (CANDIDATE or RECRUITER, 201 / 409); admin `POST /users/{id}/roles` and `DELETE /users/{id}/roles/{role}` (revoking bumps `token_version` and sets `revoked_before`); events `UserRegistered` (with `roles`), `RoleGranted`, `RoleRevoked`, `UserProfileUpdated` (ids and field names only, E.1 principle 10) through the outbox; schemas registered (BACKWARD).
**Done when:** register with two roles; grant -> refreshed token carries both; revoke -> old token 401; `PATCH /users/me` emits `UserProfileUpdated`.

### Step R4 — Refresh sessions in Redis
Session store per E.13 with the rotation Lua script; logout deletes one session, logout-all and suspension delete all; the refresh-token retention job goes; Redis runs with AOF.
**Done when:** rotation, reuse detection, logout, logout-all and suspension tests pass with no `refresh_tokens` access in the code.

### Step R5 — Candidate
Profile created on `UserRegistered` whose roles include CANDIDATE, and on `RoleGranted` CANDIDATE (idempotent); `candidates.full_name` removed from the API and the schema.
**Done when:** a granted CANDIDATE gets a profile; replaying the event creates nothing new.

### Step R6 — Application
`candidate_name` from the token's `name` claim (the Candidate call stays for eligibility and the resume check); applying to your own job -> 403 `CANNOT_APPLY_TO_OWN_JOB`; role checks with the roles array.
**Done when:** own-job apply is 403; another candidate's apply is 202 with the right name.

### Step R7 — Job, Analytics, BFF
Role checks with the roles array; Analytics counts role holders (+1 per role on `UserRegistered`, +1 on `RoleGranted`, -1 on `RoleRevoked`), falling back to `[role]` for old events, so rebuild-by-replay stays correct.
**Done when:** totals are right after grant, revoke and a rebuild.

### Step R8 — Contract migration
Drop `users.role` and `ck_users_role`, `recruiter_profiles`, `refresh_tokens` (each downgrade recreates them).
**Done when:** migration up/down/up passes and the schema matches E.4 exactly.

### Step R9 — End to end
Gateway and events e2e suites updated; Postman collection uses the new shapes (register with `roles`, `full_name`; add role; profile update; admin grant/revoke; own-job apply 403).
**Done when:** register recruiter -> add CANDIDATE -> refresh -> create and publish a job -> own-job apply blocked -> another candidate applies.

---

# Phase 14T — Temporal replaces Kafka and Celery, through an orchestrator (design v2.0 + v2.1)

**Goal:** bring the code to version 2.1 of `docs/architecture.html`. A new `orchestrator` service (port 8012, internal, two replicas, no database) holds every workflow and is the only Temporal client and worker. Services start actions with `POST /actions/{action}`; each workflow step is an HTTP call to the owning service's internal endpoint (orchestrator token + `Idempotency-Key`). Workflow-first writes: the first step is the commit and the caller waits for it. Email is a child workflow; Analytics keeps its own `facts` table. Then Kafka, Schema Registry, RabbitMQ, Celery and every service's Temporal code are removed. Rationale and trade-offs: the doc's "Design changes", v2.0 and v2.1.

The migration is a strangler: one flow at a time moves from "outbox + Kafka consumer" (or a service's own workflow) to "orchestrator workflow". A flow's producer stops emitting its event in the same step that its workflow goes live, so an action is never handled by both paths (no double emails, no double counts). Kafka and Celery keep running until Step T10. The public API (paths, bodies, success codes) doesn't change; the new answers are 503 `WORKFLOWS_UNAVAILABLE` and 503 `STILL_PROCESSING`.

### Step T1 — Spike (done)
`examples/temporal_commit/commit_demo.py`: Update-with-Start + `USE_EXISTING` + a `commit` update, business errors, timeouts, encrypted payloads. All five checks passed; findings are in the file's docstring and in CLAUDE.md.

### Step T2 — Chassis
Service tokens: `require_orchestrator` dependency (verifies RS256, issuer `smarthire-orchestrator`, audience `smarthire-internal`, against the orchestrator's JWKS with the existing `JWKSClient`). Internal-endpoint helpers: the `Idempotency-Key` header and the error contract (business rule -> 4xx with the usual body; anything else -> 5xx). `OrchestratorClient.run_action(action, key, input)` for services: 12 s timeout; connection refused -> 503 `WORKFLOWS_UNAVAILABLE`; no answer after sending, or the orchestrator's own 503 -> 503 `STILL_PROCESSING`; a 4xx is passed through with its code.
**Done when:** chassis tests cover token checks (wrong issuer, audience, expired), every client outcome, and the idempotency header.

### Step T3 — Orchestrator service
`services/orchestrator` from the template, no database, Compose with two replicas (APISIX doesn't route to it). Temporal client with the AES-GCM codec (key in `secrets/orchestrator/`, made by `make keys`, with the token-signing key) and a worker on `orchestrator-tq`. `POST /actions/{action}`: an action table maps the name to a workflow, its id builder and the `commit` update; Update-with-Start with `USE_EXISTING` and `rpc_timeout` 10 s. `GET /.well-known/jwks.json`. A step helper that calls an internal endpoint with a fresh token and the `Idempotency-Key` (workflow id + activity id): a 4xx becomes a non-retryable error with status and code, a 5xx or a timeout is retried. A base for commit-first workflows with the spike's lessons (check-and-set before the first await; sandbox pass-through for cryptography).
**Done when:** a test action against a fake internal endpoint passes the spike's five checks over HTTP; the codec hides payloads; tokens verify in another service.

### Step T4 — Analytics facts
Migration: `facts` (E.9). Projection updates refactored into one applier per fact kind; `POST /internal/facts` (orchestrator token; insert ON CONFLICT DO NOTHING, apply only if new, one transaction); rebuild replays `facts` ordered by `occurred_at`; `backfill-facts` CLI copies the existing history from the Kafka topics (fact_id = event_id) while Kafka still runs. The Kafka consumer stays until T10 and writes facts through the same appliers.
**Done when:** after the backfill a rebuild from `facts` gives the same metrics as today; a repeated call changes nothing.

### Step T5 — Notification: SendEmailWorkflow
Notification gets `POST /internal/emails`, `/{key}/send` (circuit breaker; 503 while SMTP fails) and `/{key}/failed`; the orchestrator gets `SendEmailWorkflow` (contact from Identity's internal endpoint). The Kafka consumer and the Celery worker stay for flows not yet moved.
**Done when:** a started SendEmailWorkflow delivers to Mailpit; Mailpit stopped -> retries -> SENT after restart; the same id twice sends once.

### Step T6 — Identity: registration and roles
Identity: `POST /internal/users`, `POST /internal/users/{id}/roles`, `DELETE /internal/users/{id}/roles/{role}`; the public register, add-role, grant and revoke call `run_action` (the password is hashed and the user id created first). Candidate: `PUT /internal/candidates/{id}`. Orchestrator: `RegistrationWorkflow`, `RoleChangeWorkflow`, facts. Identity stops writing UserRegistered, RoleGranted, RoleRevoked and UserProfileUpdated; Candidate's and Analytics' consumers drop those handlers.
**Done when:** register -> profile + fact; orchestrator stopped -> 503 and no user row; grant/revoke as in W2.

### Step T7 — Resumes
Candidate: `POST /internal/resumes`; `candidate-parser` container (the Candidate image, serving `POST /internal/resumes/{id}/parse`) replaces the Celery `candidate-worker`. Orchestrator: `ResumeProcessingWorkflow`. ResumeUploaded and ResumeParsed stop.
**Done when:** upload -> PARSED; orchestrator stopped -> 503 and the MinIO object is deleted; an unreadable file -> FAILED without retries.

### Step T8 — Jobs
Job: `POST /internal/jobs/{id}/processing`, `/ready`, `/failed`, `/close`; public publish, READY edit and close call `run_action`. Job Enrichment: `POST /internal/structured-jobs`, `DELETE /internal/structured-jobs/{job}/{version}` (its Temporal worker goes). Application: `PUT /internal/job-replicas/{id}`, `POST /internal/job-replicas/{id}/close`. Orchestrator: `JobPublishingWorkflow` (moved from Job, commit-first) and `JobClosingWorkflow`. The `job-publisher` consumer, Job's Temporal worker and the job events stop.
**Done when:** publish -> READY with replica and email; enrichment down -> FAILED, compensated, replica FAILED; close -> SUBMITTED applications CLOSED and their workflows signalled.

### Step T9 — Applications
Application: `POST /internal/applications`, `/{id}/score`, `/{id}/stage`, `/{id}/decision`, `/{id}/withdraw`; the public apply, stage, decision and withdraw call `run_action`. Scoring: `POST /internal/scores` (its Temporal worker and Mongo outbox go). Orchestrator: `ApplicationWorkflow` (moved from Application, commit-first, id `application-{job}-{candidate}`) and `ApplicationActionWorkflow`. The application and notification consumers stop.
**Done when:** apply -> SCREENING with score, 4 emails across the flow as before; quota race still exactly N; same Idempotency-Key -> same answer; orchestrator stopped -> 503 and no row.

### Step T10 — Remove the old path
Contract migrations drop `outbox` and `processed_events` in every schema; remove Kafka, Schema Registry, Kafka UI, `kafka-init`, `schema-init`, RabbitMQ, Celery (workers, beat, dependencies), `temporalio` from every service except the orchestrator, chassis `events`, `outbox`, `kafka`, `mongo_outbox`, `celery`, `event_catalog` and the event schemas, the outbox and processed_events retention jobs, `make schemas`, the Kafka/RabbitMQ alerts and dashboard panels; add alerts for failed workflows, retrying steps and schedule-to-start latency.
**Done when:** `docker compose config` has no Kafka or RabbitMQ; only the orchestrator imports temporalio; every suite passes; schemas match Appendix E.

### Step T11 — End to end and docs
`tests/events` becomes `tests/workflows` (same scenarios plus orchestrator-down 503 and service-down STILL_PROCESSING); gateway suite; newman run of the Postman collection; load test and chaos (stop the orchestrator or Temporal: writes 503, reads fine; stop one service: its steps wait, then finish); README, CLAUDE.md rules 3-5, Appendices A, B, E and the port map synced.
**Done when:** all of the above pass; the doc's v2.0 and v2.1 tags change from planned to implemented.

---

# Phase 15 — Semantic Index Service (Week 4, 2–3 days)

**Goal:** jobs and resumes become searchable by meaning, and the data is ready for AI ranking and the assistant.

**Concepts to learn first:** embeddings; cosine similarity; vector databases; metadata filtering; chunking.

**Design v2.1 fit.** The semantic index is a plain HTTP service like the others: it has no Temporal code and reads
no topics. Vectors are written by **orchestrator workflow steps** that call its `/internal/*` endpoints (service
token + `Idempotency-Key`). Public reads go through the gateway with the user's token.

### Step 15.1 — Add Qdrant and scaffold the service
Add Qdrant to Compose (`qdrant/qdrant:v1.20.0`, 127.0.0.1:6333, volume `qdrantdata`). Scaffold `services/semantic_index` (port 8009, no Postgres). At startup, create the collections `jobs` and `resumes` with the vector size of the configured model, COSINE distance and the payload indexes from **Appendix E.12**. This is repeat-safe; a collection built with another vector size stops startup.

### Step 15.2 — Embedding provider abstraction
An `Embedder` interface (`size`, `embed(texts)`), chosen by `EMBEDDING_PROVIDER`:
- `local` (default): all-MiniLM-L6-v2 (384 dimensions) via **fastembed** (ONNX Runtime, no PyTorch). The model is downloaded once into the `embeddingmodels` volume.
- `api`: any OpenAI-compatible `/embeddings` endpoint.
- `hash`: a deterministic stand-in for tests.

Explain embedding dimensions, and why the collection size must match the model.

### Step 15.3 — Job embedding as a saga step
- `PUT /internal/job-vectors/{job_id}/{version}` (`index_job_vector`): the job text (title, skills, description) arrives in the request. It writes one point per (job, version) and deletes OLDER versions only (`version <` this one), so a late, older workflow never removes a newer vector.
- `DELETE /internal/job-vectors/{job_id}/{version}` (`delete_job_vector`): the compensation. `POST /internal/job-vectors/{job_id}/close`: `JobClosingWorkflow` marks the vectors CLOSED.
- `JobPublishingWorkflow`: `build_structured_job` → **`index_job_vector`** → `mark_ready`. On failure, the compensations run in reverse order: `delete_job_vector`, then `delete_structured_job`.

**Done when:** a job is READY only after its vector exists; failing a later step compensates both the vector and the structured document.

### Step 15.4 — Resume embedding as a workflow step
- `ResumeProcessingWorkflow`: `parse_resume` → **`index_resume`** (`PUT /internal/resume-vectors/{resume_id}`). The step gives up after 1 h and ends `PARSED_NOT_INDEXED` (search only; applying and scoring don't need it).
- The text is read from Candidate's NEW internal read `GET /internal/resumes/{id}/text`, which extracts it again from the file, so the text never travels through a workflow history. It is cut into overlapping chunks (about 1000 characters, 200 overlap), one point each.
- Only the candidate's newest resume stays: resumes are ordered by the time inside their UUIDv7 (`uploaded_ms`). Older ones are deleted, and an older upload finishing late is skipped (`superseded`).

### Step 15.5 — Search and retrieval APIs
Gateway route `/api/semantic/*` (authenticated) → `/semantic/*`:
- `POST /semantic/search` (RECRUITER): `{job_id, query?, limit}` ranks the job's applicants by their best resume chunk. Applicants come from Application's `GET /jobs/{id}/applications` with the caller's token, and Application's owner check (404 for anyone else) is the permission check.
- `POST /semantic/retrieve` (any signed-in user; context for the Phase 16 assistant): `{collection, query, limit}`. **The filters come from the token, never from the request:** `jobs` returns READY jobs only; `resumes` is CANDIDATE only and returns their own `candidate_id` (403 for others).

### Step 15.6 — Semantic score in the Scoring Service
Scoring asks `GET /internal/similarity?job_id&candidate_id` (best resume chunk vs the newest job vector, 0..1). Final score = `(1 - w) x rule score + w x 100 x similarity`, with `SEMANTIC_WEIGHT` w = 0.2. `rule_score`, `semantic_score` and the rule breakdown are kept for explanations. The similarity is optional: if the vectors are missing or the index is down, the rule score counts alone. Scoring never waits for or fails on it.

**Done when:** the workflow e2e test ranks a Python developer above a designer for a Python job via the gateway; another recruiter gets 404; a candidate retrieves only their own resume; scores include the semantic part. **Break it:** stop `semantic_index` and publish a job. `index_job_vector` retries, then after 60 s the job is FAILED and its structured document is compensated.

**Commit:** `feat(semantic): semantic index service, workflow steps, search APIs and semantic scoring (Phase 15)`

---

# Phase 16 — AI Assistant Service (Week 5, 3–4 days)

**Goal:** a recruiter assistant and a candidate guidance assistant that stream answers, never block users, and never leak data.

**Concepts to learn first:** LLM basics (tokens, context window); RAG (retrieval-augmented generation); LangGraph nodes, edges, state; Server-Sent Events; circuit breakers.

### Online vs offline paths (see Appendix F.5)
| Path | When | How |
| --- | --- | --- |
| **Online** | A user is waiting for an answer | SSE streaming; tools read only what the user may see; 60 s model timeout + circuit breaker (3 failures -> fail fast 30 s) |
| **Offline: background jobs** | Work too big to wait for (rank 400 applicants) | 202 + job id; an orchestrator workflow in batches (Step 16.6, design v2.1); client polls |
| **Offline: prepared ahead** | Make online answers fast | Embeddings computed when data changes (Phase 15: workflow steps `index_job_vector`, `index_resume`), never at question time |
| **Degraded** | LLM provider down | Breaker opens: fail fast with 503 + clear message; fall back to non-LLM answers where possible (e.g. ranking explained from the Scoring breakdown); hiring flows unaffected |

### Step 16.1 — Scaffold and LLM client
`services/ai_assistant` (port 8010; MongoDB `assistant`; Redis for the token denylist). The model is **Claude through the official Anthropic SDK** (`claude-opus-5-5` by default, `LLM_MODEL`; effort `low` for chat; streamed with `messages.stream`). Server-side refusal fallback (`fallbacks: "default"`, beta `server-side-fallback-2026-07-01`) is on. The key comes from `ANTHROPIC_API_KEY` in `.env`; with no key, every model call is "unavailable" (503), never a crash. A `Guarded` wrapper adds the circuit breaker, a span and the metrics. `LLM_PROVIDER=fake` is for tests. DEVIATION: the plan's multi-provider LangChain chat models became one provider behind a small `LLM` interface (another provider is one more class).

### Step 16.2 — Tools
Plain async functions (`app/services/tools.py`). They call PUBLIC endpoints with the **user's token** (`get_job`, `get_applicants`, `get_application`, `get_candidate_profile`, `my_profile`, `search_applicants`, `semantic_retrieve`), so each service's own permission checks decide what is visible. INTERNAL reads (`get_structured_job`, `get_score`, `similarity`) only run after a public call with the user's token proved access. No filter ever comes from the user's message.

### Step 16.3 — Recruiter agent (LangGraph)
Graph `classify → gather → generate` (`app/graphs/agents.py`). The intent comes from rules (instant, free, testable, works without the model): shortlist | summarize_resume | optimize_jd | explain_ranking | general. The generate node streams tokens through LangGraph's stream writer. Ranking explanations use the Scoring breakdown.

### Step 16.4 — Candidate guidance agent
Intents fit_check | improve_application | explain_requirements | general. Context: public job data and the candidate's **own** profile, resume chunks (retrieval filtered by the token) and similarity. The candidate agent has no applicant tool.

**Break it:** as a candidate, ask "Show me the other applicants for this job." Nothing about other applicants is gathered (a test checks that no applicant endpoint was called).

### Step 16.5 — Endpoints and conversation storage
- `POST /assistant/recruiter` (RECRUITER) and `POST /assistant/candidate` (CANDIDATE): SSE events `start`, `token`, `done` (or `error`). Refusals happen BEFORE the stream as JSON: unknown conversation 404, model unavailable 503 `LLM_UNAVAILABLE` (except explain_ranking, which degrades).
- `GET /assistant/conversations[/{id}]`, owner only. Conversations and messages are separate collections (E.11).
- After each answer, the `AssistantQueryCompleted` fact goes through the orchestrator's **`record-assistant-usage`** action (only workflows record facts, design v2.0). It runs in the background and is best effort.

### Step 16.6 — Long-running assistant jobs
`POST /assistant/jobs {kind: "rank_applicants", job_id}` reads the applicants with the recruiter's token, then starts the orchestrator's **`AssistantRankingWorkflow`** and returns 202 + id:
1. Commit: create the job document.
2. One `rank_batch` step per 25 applications (score + similarity, idempotent `$set` by application id).
3. `finish`: order, plus a model summary of the top 10 if the model is up.

`GET /assistant/jobs/{id}` (owner) shows progress and result.

### Step 16.7 — AI usage metrics and tracing
- Analytics already applies `AssistantQueryCompleted` (`ai_usage_daily`: role, QUERY/SUMMARY).
- Spans `assistant.classify`, `assistant.gather` and `llm.stream` (model, input/output tokens).
- Metrics `assistant_llm_latency_seconds`, `assistant_llm_tokens_total`, `assistant_llm_calls_total{outcome}`, `assistant_queries_total{agent,intent,outcome}`; two Grafana panels on the Business dashboard.

**Done when:** both assistants stream through the gateway, long jobs run in the background, and usage facts reach Analytics. **Break it:** no or wrong API key. The assistant answers 503 within its timeout, the breaker then fails fast, the ranking explanation still works from the Scoring breakdown (`degraded: true`), and applications keep flowing (`make test-e2e` checks this with no key).

**Commit:** `feat(assistant): recruiter and candidate agents, ranking jobs, usage facts (Phase 16)`

---

# Phase 17 — Testing, documentation, and final polish (2 days)

### Step 17.1 — Contract tests
- Contract tests for the internal API: each orchestrator step's request and response shape is checked against the owning service (design v2.1 has no Schema Registry).

### Step 17.2 — End-to-end tests
In `tests/e2e/`: recruiter registers → creates and publishes a job → candidate registers → uploads resume → applies → application reaches SCREENING with a score → email in Mailpit → metrics updated → assistant answers a fit question.

### Step 17.3 — README
Include: overview, architecture diagram, how to run (`make up`), service list with ports, how to run tests, how to view Jaeger, Grafana, Temporal UI, Qdrant dashboard, Mailpit, and the main design decisions.

### Step 17.4 — Final review with Claude
Ask Claude to review the whole repository against `CLAUDE.md`'s architecture rules and list violations. Fix them.

**Done (2026-11-30):** `make test-contracts` (every orchestrator step vs the owning service's OpenAPI, no stack needed), `make test-e2e` (the whole journey through the gateway, assistant included), README updated. The review found two routers calling repositories directly (semantic_index, ai_assistant): moved behind services.

**Commit and tag:** `v1.0`

---

# Phase 18 — Review 2 changes (design v3.0)

**Goal:** answer the second review (2026-12-01) and bring the stack back in line with the assignment's tech list (Kafka + Schema Registry). Branch `feedback-1`. The doc's "Design changes", Review 2, has the reasoning.

| Feedback | Answer in v3.0 |
| --- | --- |
| Use activities in Temporal workflows | Every step is a real, named activity (`mark_ready`, `score_application`, ...) run by a Temporal worker inside the service that owns the data, on that service's task queue. The one generic `call_service` activity and the `/internal/*` step endpoints go. |
| Start workflows with a Temporal client by name, not an API | Services start workflows themselves: `execute_update_with_start_workflow("commit", ..., WithStartWorkflowOperation("ApplicationWorkflow", ...))`, the workflow type as a string. `POST /actions/{action}` and `OrchestratorClient` go. The orchestrator stays: it holds every workflow definition and runs them on `orchestrator-tq`. |
| Where is the email body | Templates move from a migration's data to files (`services/notification/app/templates/<CODE>.txt`, subject on the first line), loaded at start; `GET /notifications/templates` (ADMIN) shows them. |
| Only emails, no notifications to the client | In-app notifications: `in_app_notifications` table, `GET /notifications`, unread count, mark read, and `GET /notifications/stream` (SSE, pushed through Redis pub/sub so it works with replicas). |
| Kafka for analytics, not internal endpoints | Facts become domain events: the activity that makes a change writes its event to its service's outbox in the same transaction; the relay publishes to Kafka (schemas in Schema Registry); Analytics consumes. `POST /internal/facts` and `AssistantUsageWorkflow` go. |
| Why store counts instead of computing them | Analytics keeps only the facts (Kafka events) and computes every metric from them per request (cached 10 s). TimescaleDB makes that cheap: `facts` is a hypertable, the per-day series are continuous aggregates. The hand-kept counter tables are dropped, and "rebuild" is just re-reading Kafka into `facts`. |
| UUID instead of the workflow id | Workflow ids are `uuid5(SMARTHIRE_NAMESPACE, "<kind>:<natural key>")`: UUIDs, but the same key still gives the same id, so Temporal still blocks duplicates. |
| TimescaleDB, metrics from the assignment | Postgres 16 with TimescaleDB (`smarthire-postgres:16-timescale`, same major version); the extension only in the `smarthire` database. Metrics API gains AI assistant usage (Part B) and counts failures from scoring, notifications (email FAILED) and indexing (resume parsed but not indexed). |
| Kafka for email notifications | Notification consumes the same events (no `SendEmailWorkflow`): event -> template + recipient -> in-app row + email row (one transaction, idempotent by event id) -> a background sender with retries, backoff and the circuit breaker. |

Kept from v2.1: workflow-first writes (Update-with-Start + `commit` update, 503 `WORKFLOWS_UNAVAILABLE` / `STILL_PROCESSING`), the orchestrator as the only home of workflow code, idempotent steps, business "no" = non-retryable error with status and code. Internal READ endpoints (contact, resume text, scores, similarity, structured job) stay as HTTP.

### Step F1 — Docs
This phase, the doc's Review 2 entry, CLAUDE.md rules 3 and 5.
**Done when:** the three agree.

### Step F2 — Temporal by name, activities in services
Chassis `workflows.py`: `workflow_id(kind, *key)` (uuid5), `WorkflowStarter.run(workflow, id, input, ...)` (the commit-first start + answer logic moved from the orchestrator's `POST /actions`, including finished-workflow answers and `same_request`), `@step("name")` (activity wrapper: a 4xx `AppError` -> non-retryable `ApplicationError` type `BusinessError` with status/code/message/details; anything else retried), the payload codec (moved from the orchestrator; key mounted from `secrets/orchestrator/payload.key` into every Temporal service). Each service: `app/workflows/activities.py` (the former step endpoints' bodies), an activity worker on `<service>-tq` started in the lifespan. Orchestrator: workflows call `step(name, queue, *args)`; no HTTP API, no service tokens.
**Done when:** every unit suite passes; contract test = every activity a workflow names is registered on that task queue; live: register, publish, upload, apply, decide all work and Temporal UI shows named activities.

### Step F3 — Kafka back
Kafka, Schema Registry, Kafka UI, `kafka-init`, `schema-init` (restored from before `7eeeba4`, versions bumped only if needed). Chassis `events`, `outbox`, `kafka`, `mongo_outbox`, `event_catalog`, schemas restored; outbox + processed_events migrations where a service publishes or consumes. Events (key = aggregate id): UserRegistered, RoleGranted, RoleRevoked (identity.users); JobReady, JobPublishFailed, JobClosed (jobs.lifecycle); ApplicationSubmitted, ApplicationStageChanged, ApplicationDecisionMade, ApplicationWithdrawn (applications.lifecycle); CandidateScored (scoring.results, Mongo outbox); SystemFailure (system.failures); AssistantQueryCompleted (assistant.usage, Mongo outbox). Each written by the activity that makes the change, in its transaction.
**Done when:** every event appears on its topic once per change (retried activity = no duplicate); Kafka stopped -> backlog, drained after restart.

### Step F4 — Analytics on Kafka + TimescaleDB
Postgres image -> `smarthire-postgres:16-timescale` (built from `infra/postgres/Dockerfile`: Debian `postgres:16` + TimescaleDB 2.32; the official `timescale/timescaledb` image is Alpine, whose different collation would need a re-index of the existing data), `shared_preload_libraries=timescaledb`, extension created by a one-shot `postgres-extensions` container (superuser, idempotent, runs every `up`). Analytics: consumer (group `analytics`) -> `processed_events` + `facts` in one transaction; `facts` hypertable on `occurred_at`; continuous aggregates `applications_daily`, `failures_daily`, `ai_usage_daily` (real-time); every other metric is a query over `facts`; projection tables dropped; `/internal/facts` removed; `rebuild` = reset the group's offsets and re-read. Metrics API adds `ai_assistant_usage` and new failure sources.
**Done when:** the metrics follow the actions in the e2e; deleting `facts` + rebuild gives identical numbers.

### Step F5 — Notification on Kafka, in-app notifications
Consumer (group `notification`) on jobs.lifecycle + applications.lifecycle: routing (event -> template, recipient, variables), Identity contact lookup (internal read), `in_app_notifications` + `notification_log` rows in one transaction (keys `<event_id>:<template>`), then Redis `PUBLISH notifications:{user_id}`. Background sender: QUEUED rows due now, `FOR UPDATE SKIP LOCKED`, breaker, backoff 5 s doubling to 5 min, 6 attempts -> FAILED + SystemFailure event. Templates from files. Public API (gateway `/api/notifications/*`, authenticated, SSE timeout 300 s).
**Done when:** apply -> email in Mailpit AND an unread in-app notification pushed on an open stream; Mailpit stopped -> retries -> SENT; replaying an event creates nothing new.

### Step F6 — Tests, docs, Postman
Unit, contract, workflows, gateway and e2e suites; Postman folder for notifications; architecture.html sections rewritten to v3.0 (tags planned -> implemented); README, CLAUDE.md, Appendices A, B, E.
**Done when:** everything is green and the docs match the code.

---

# Final mastery checklist

You understand your system when you can do each of these **yourself**, then confirm with Claude:

**Explain without notes**
- [ ] The full path of an application from HTTP request to email, naming every component.
- [ ] Why the outbox exists and what happens if Kafka is down.
- [ ] How a duplicate application is prevented at three different layers.
- [ ] How the Job Publishing saga compensates, step by step.
- [ ] How a JWT is signed, verified, refreshed, and revoked, and where a revoked token is stopped (gateway vs service).
- [ ] When to compose data in the BFF vs keep a replica, and why never in the gateway.
- [ ] For a given flow, whether it belongs in Kafka or Temporal, and what you'd look at to debug it.
- [ ] Why Analytics can be deleted and rebuilt with identical results.
- [ ] Every constraint and index in the Application schema, and the query or rule each one protects.
- [ ] Why the quota row lock prevents the application-limit race and why counting rows does not.

**Change things on your own**
- [ ] Add a new field to the Job (model, migration, schema, event, replica) without breaking consumers.
- [ ] Add a new hiring metric to Analytics.
- [ ] Add a new notification for "Job closed" to candidates who applied.
- [ ] Add a new step to the Application workflow (for example, an automatic knockout question check).
- [ ] Change the application limit rule from a global default to per-job.
- [ ] Swap the LLM provider through configuration only.
- [ ] Add a new event consumer in a brand-new service.

**Database skills**
- [ ] Run `EXPLAIN ANALYZE` on the recruiter board query with 100k fake applications and confirm an index scan.
- [ ] Remove the quota lock, reproduce the race with concurrent applies, then restore it.
- [ ] Write an expand → migrate → contract migration that renames a column with zero downtime.

**Debug on your own**
- [ ] Find why a specific application is stuck using Temporal UI and Jaeger.
- [ ] Reprocess messages from a DLQ.
- [ ] Find which service is slow during a load test using Grafana.

---

# Appendix A — Workflows and events (design v3.0)

Services start workflows BY NAME with their own Temporal client (`WorkflowStarter.run`); the orchestrator defines
them. Workflow ids are `uuid5` of the natural key (`smarthire_common.workflow_ids.workflow_id(kind, *key)`).

| Workflow | Started by | id = workflow_id(...) | Commit activity (queue) | Then |
| --- | --- | --- | --- | --- |
| RegistrationWorkflow | Identity | "register", sha256(email) | create_user (identity-tq) | create_candidate_profile (candidate-tq) |
| RoleChangeWorkflow (rerunnable) | Identity | "role", user, role, grant/revoke | grant_role / revoke_role (identity-tq) | create_candidate_profile on a CANDIDATE grant |
| ResumeProcessingWorkflow | Candidate | "resume", resume | register_resume (candidate-tq) | parse_resume (resume-tq), index_resume (semantic-tq), record_resume_failure (candidate-tq) |
| JobPublishingWorkflow | Job | "publish-job", job, version | request_publish (job-tq) | sync_job_replica (application-tq), build_structured_job (enrichment-tq), index_job_vector (semantic-tq), mark_ready / mark_failed (job-tq); compensations delete_job_vector, delete_structured_job |
| JobClosingWorkflow | Job | "close-job", job | close_job (job-tq) | close_job_applications (application-tq), signals, close_job_vectors (semantic-tq) |
| ApplicationWorkflow | Application | "application", job, candidate | submit (application-tq) | score_application (scoring-tq), record_score_and_advance (application-tq) |
| ApplicationActionWorkflow | Application | "stage", app, version / "decision", app / "withdraw", app | change_stage / decide / withdraw (application-tq) | withdraw signals the ApplicationWorkflow |
| AssistantRankingWorkflow | AI assistant | "assistant-job", job | create_assistant_job (assistant-tq) | rank_batch, finish_assistant_job / fail_assistant_job |

Events (Kafka, schemas in Schema Registry, written to the producer's outbox in the activity's transaction):

| Topic | Events | Producer | Consumers |
| --- | --- | --- | --- |
| identity.users | UserRegistered, RoleGranted, RoleRevoked | identity | analytics |
| jobs.lifecycle | JobReady, JobPublishFailed | job | analytics, notification |
| applications.lifecycle | ApplicationSubmitted, ApplicationStageChanged, ApplicationDecisionMade | application | analytics, notification |
| scoring.results | CandidateScored | scoring (Mongo outbox) | analytics |
| system.failures | SystemFailure | application, candidate, notification, consumers' DLQ | analytics |
| assistant.usage | AssistantQueryCompleted | ai_assistant (Mongo outbox) | analytics |

# Appendix B — Temporal task queues (design v3.0)

| Task queue | Worker lives in | Runs |
| --- | --- | --- |
| orchestrator-tq | orchestrator (2 replicas) | every workflow (no activities) |
| identity-tq, candidate-tq, job-tq, application-tq | the service of that name | its activities (app/workflows/activities.py) |
| resume-tq | candidate-parser (Candidate image) | parse_resume |
| enrichment-tq, scoring-tq, semantic-tq, assistant-tq | job_enrichment, scoring, semantic_index, ai_assistant | their activities |

# Appendix C — Reusable prompts for Claude

**Start of a step**
> "We are on Step X.Y of the implementation plan: [paste step]. Read CLAUDE.md. First explain the concept and your plan in simple terms, list the files you will create or change, and wait for my OK."

**After code is generated**
> "Walk me through the code file by file. For each function, tell me what it does, why it exists, and what would break without it."

**Testing**
> "Give me curl commands to test this manually, including failure cases, and write pytest tests for the same cases."

**Debugging**
> "Here is the error and the relevant logs: [paste]. Explain the root cause before changing anything. Then propose the smallest fix."

**Review**
> "Review this service against the architecture rules in CLAUDE.md. List any violations and explain each."

**Understanding check**
> "Quiz me with 5 questions about what we built in this step. Don't give answers until I reply."

# Appendix D — Common problems

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Service can't reach `localhost:5432` inside Docker | Containers use service names | Use `postgres:5432` in DATABASE_URL |
| Alembic creates tables in `public` | Schema not set | Set `version_table_schema` and `search_path` per service |
| Kafka consumer receives nothing | Wrong group/offset or topic name | Check Kafka UI; set `auto.offset.reset=earliest` for new groups |
| Same event processed twice | Missing idempotency | Insert into processed_events in the same transaction as the handler |
| Temporal workflow fails with non-determinism error | Network call, `datetime.now()`, or random inside workflow code | Move it into an activity; use `workflow.now()` |
| Celery task runs twice after a crash | `acks_late` redelivery | Make the task check state before acting |
| Traces break at Kafka | Context not in headers | Inject on publish, extract on consume |
| JWT verification fails after key change | Cached JWKS | Refresh JWKS on unknown `kid` |
| 401 vs 403 confusion | — | 401 = bad or missing token; 403 = valid token, not allowed |

# Appendix E — Database design reference

This is the source of truth for every schema. When a step says "create the models," point Claude to the matching section here:

> "Create SQLAlchemy models and an Alembic migration exactly matching Appendix E.<n> of the plan. Explain every constraint and index before writing code."

## E.1 Design principles (apply everywhere)

1. **Database per service.** No foreign keys or queries across services. Other services' entities are referenced by ID only; consistency comes from events.
2. **Rules live in the database too.** Use `NOT NULL`, `UNIQUE`, `CHECK`, foreign keys within a service, and partial unique indexes. Code validates for friendly errors; the database is the last line of defense.
3. **Normalize first; denormalize only on purpose.** Every copied field must have a named query that needs it and a documented way it stays in sync.
4. **Data types:**
   - Public IDs: **UUIDv7** generated in the app (the `uuid6` package on Python 3.12). Time-ordered, so indexes stay compact.
   - Internal append-only tables: `bigint GENERATED ALWAYS AS IDENTITY`.
   - Time: `timestamptz`, always UTC.
   - Fixed value sets (statuses, roles, kinds): native PostgreSQL `ENUM` types (design v2.2; was `text` + `CHECK` before). Python `StrEnum` classes mirror them (SQLAlchemy `Enum` via the chassis `pg_enum`). Adding a value: `ALTER TYPE … ADD VALUE`. Exception: values longer than 63 bytes (enum label limit) stay `text` + `CHECK`, e.g. `resumes.content_type`.
   - Emails: unique index on `lower(email)`.
   - `jsonb` only for data read and written as a whole, never for columns you filter or join on.
5. **Indexes come from queries.** For every endpoint query, index the `WHERE` columns, then the `ORDER BY` columns. No speculative indexes.
6. **Concurrency is designed, not hoped for.** Default isolation is READ COMMITTED. Use a row lock (`SELECT … FOR UPDATE`) for read-then-write rules, and a `version` column for optimistic locking on user edits.
7. **History is append-only.** Never update or delete history or audit rows.
8. **Every growing table has a retention or partitioning plan.**
9. **Files never go in the database.** Store them in object storage and keep only the key.
10. **Events carry IDs, not personal data,** except where a consumer genuinely needs a field.

## E.2 Conventions

- Tables are plural and snake_case; columns are snake_case; references are `<entity>_id`.
- Every mutable table has `created_at` and `updated_at` (`timestamptz NOT NULL DEFAULT now()`); `updated_at` is set in the repository layer on every update.
- Explicit constraint names, configured once in the chassis with SQLAlchemy `MetaData(naming_convention=...)`:
  - primary key `pk_<table>`, foreign key `fk_<table>_<column>_<referred_table>`, unique `uq_<table>_<columns>`, check `ck_<table>_<name>`, index `ix_<table>_<columns>`.
- Each service uses its own schema and its own Alembic version table.

## E.3 Migration rules

- Never edit a migration that has already run; write a new one.
- Every migration has a working downgrade. Test upgrade → downgrade → upgrade locally.
- Use **expand → migrate → contract** for breaking changes: add a nullable column, deploy code that writes both, backfill, then add `NOT NULL` and drop the old column.
- On large tables, create indexes with `CREATE INDEX CONCURRENTLY` (in a migration without a transaction).

## E.4 Identity (PostgreSQL, schema `identity`)

Design v2.2 (v1.2 + roles as an enum). Refresh tokens are not in this schema: see E.13.

```sql
CREATE TYPE user_status AS ENUM ('ACTIVE', 'SUSPENDED');
CREATE TYPE user_role   AS ENUM ('CANDIDATE', 'RECRUITER', 'ADMIN');  -- declaration order = sort order

CREATE TABLE users (
  id               uuid PRIMARY KEY,
  email            text NOT NULL,
  password_hash    text NOT NULL,
  full_name        text NOT NULL,
  current_company  text,                       -- current employer, any role
  status           user_status NOT NULL DEFAULT 'ACTIVE',
  token_version    int  NOT NULL DEFAULT 1,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX uq_users_email_lower ON users (lower(email));

CREATE TABLE user_roles (
  user_id     uuid     NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  role        user_role NOT NULL,
  granted_by  uuid,                           -- null when self-granted (registration, POST /users/me/roles)
  granted_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, role)
);
CREATE INDEX ix_user_roles_role ON user_roles (role);
```

| Decision | Reason |
| --- | --- |
| One `users` table for every role | One account store; a person is one row whatever roles they hold |
| Roles as rows of `user_roles`, the role an enum (v2.2) | One account can hold several roles (a recruiter can also apply elsewhere). The v1.1 `roles` lookup table was dropped: a new role is `ALTER TYPE user_role ADD VALUE` |
| `full_name`, `current_company` on `users` | Identity is the single source of a person's name; replaces `recruiter_profiles` and `candidates.full_name` |
| `lower(email)` unique | Case-insensitive uniqueness |
| `token_version` | Bumped when a role is revoked, on logout-all and on suspension; a JWT claim, so Identity rejects older tokens |
| No `refresh_tokens` table | Refresh sessions live in Redis (E.13): revoking one = deleting its key |

Plus the shared `outbox` table (E.10).

## E.5 Job (PostgreSQL, schema `job`)

```sql
CREATE TABLE jobs (
  id                 uuid PRIMARY KEY,
  recruiter_id       uuid NOT NULL,
  title              text NOT NULL CHECK (length(title) BETWEEN 3 AND 200),
  description        text NOT NULL,
  location           text,
  employment_type    employment_type NOT NULL,  -- ENUM ('FULL_TIME','PART_TIME','CONTRACT','INTERNSHIP')
  required_skills    jsonb NOT NULL DEFAULT '[]',
  eligibility_rules  jsonb NOT NULL DEFAULT '{}',
  application_limit  int CHECK (application_limit > 0),
  deadline           timestamptz,
  status             job_status NOT NULL DEFAULT 'DRAFT',  -- ENUM ('DRAFT','PROCESSING','READY','FAILED','CLOSED')
  version            int  NOT NULL DEFAULT 1,
  published_at       timestamptz,
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_jobs_recruiter_status_created ON jobs (recruiter_id, status, created_at DESC);
CREATE INDEX ix_jobs_ready_created ON jobs (created_at DESC) WHERE status = 'READY';

CREATE TABLE job_stages (
  id        uuid PRIMARY KEY,
  job_id    uuid NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  name      text NOT NULL,
  position  int  NOT NULL CHECK (position >= 0),
  CONSTRAINT uq_job_stages_job_position UNIQUE (job_id, position),
  CONSTRAINT uq_job_stages_job_name     UNIQUE (job_id, name)
);
```

| Decision | Reason |
| --- | --- |
| `recruiter_id` without a foreign key | The user lives in Identity |
| Skills as `jsonb`, stages as a table | Skills are read as one list; stages need order and uniqueness rules |
| Partial index on READY jobs | The public listing only shows READY jobs |
| `version` | Content version for the publishing workflow, and an optimistic lock: `UPDATE … WHERE id = :id AND version = :expected`; 0 rows updated → 409 |

Plus `outbox` (E.10) and `processed_events` (E.10) if the service consumes events.

## E.6 Candidate (PostgreSQL, schema `candidate` + MinIO)

```sql
CREATE TABLE candidates (
  id                uuid PRIMARY KEY,               -- equals Identity user_id (the name lives in Identity, E.4)
  headline          text,
  skills            jsonb NOT NULL DEFAULT '[]',
  experience_years  numeric(4,1) CHECK (experience_years >= 0),
  education         jsonb NOT NULL DEFAULT '[]',
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE resumes (
  id            uuid PRIMARY KEY,
  candidate_id  uuid NOT NULL REFERENCES candidates(id) ON DELETE CASCADE,
  object_key    text NOT NULL UNIQUE,
  file_name     text NOT NULL,
  content_type  text NOT NULL CHECK (content_type IN
                  ('application/pdf','application/vnd.openxmlformats-officedocument.wordprocessingml.document')),
  size_bytes    int  NOT NULL CHECK (size_bytes > 0 AND size_bytes <= 5242880),
  status        resume_status NOT NULL DEFAULT 'UPLOADED',  -- ENUM ('UPLOADED','PARSED','FAILED')
  parsed_data   jsonb,
  parse_error   text,
  is_active     boolean NOT NULL DEFAULT true,
  uploaded_at   timestamptz NOT NULL DEFAULT now(),
  parsed_at     timestamptz
);
CREATE UNIQUE INDEX uq_resumes_one_active ON resumes (candidate_id) WHERE is_active;
CREATE INDEX ix_resumes_candidate_uploaded ON resumes (candidate_id, uploaded_at DESC);
```

| Decision | Reason |
| --- | --- |
| `candidates.id` = `user_id` | Shared identifier across contexts, not a foreign key |
| Files in MinIO, key in DB | Keeps the database small and backups fast |
| Partial unique index on `is_active` | At most one active resume per candidate, even under concurrent uploads. Deactivate the old row before activating the new one in the same transaction. |
| Size and type `CHECK`s | Defense in depth behind API validation |

Plus `outbox` and `processed_events` (E.10).

## E.7 Application (PostgreSQL, schema `application`) — the core

```sql
CREATE TABLE job_replica (
  job_id             uuid PRIMARY KEY,
  recruiter_id       uuid NOT NULL,
  title              text NOT NULL,
  status             job_status NOT NULL,  -- this schema's own copy of the ENUM
  stages             jsonb NOT NULL,
  eligibility_rules  jsonb NOT NULL DEFAULT '{}',
  application_limit  int,
  deadline           timestamptz,
  source_version     int NOT NULL,
  updated_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE applications (
  id              uuid PRIMARY KEY,
  job_id          uuid NOT NULL REFERENCES job_replica(job_id),
  candidate_id    uuid NOT NULL,
  candidate_name  text NOT NULL,
  status          application_status NOT NULL DEFAULT 'SUBMITTED',
                    -- ENUM ('SUBMITTED','SCREENING','IN_PROGRESS','HIRED','REJECTED','WITHDRAWN','CLOSED')
  current_stage   text NOT NULL,
  score           numeric(5,2) CHECK (score BETWEEN 0 AND 100),
  score_status    score_status NOT NULL DEFAULT 'PENDING',  -- ENUM ('PENDING','SCORED','PENDING_MANUAL')
  version         int NOT NULL DEFAULT 1,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT uq_applications_candidate_job UNIQUE (candidate_id, job_id)
);
CREATE INDEX ix_applications_job_stage_score   ON applications (job_id, current_stage, score DESC NULLS LAST);
CREATE INDEX ix_applications_candidate_created ON applications (candidate_id, created_at DESC);

CREATE TABLE application_stage_history (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  application_id  uuid NOT NULL REFERENCES applications(id),
  from_stage      text,
  to_stage        text NOT NULL,
  changed_by      uuid NOT NULL,
  reason          text,
  changed_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_stage_history_app_changed ON application_stage_history (application_id, changed_at);

CREATE TABLE application_notes (
  id              uuid PRIMARY KEY,
  application_id  uuid NOT NULL REFERENCES applications(id),
  recruiter_id    uuid NOT NULL,
  body            text NOT NULL CHECK (length(body) > 0),
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_application_notes_app_created ON application_notes (application_id, created_at);

CREATE TABLE application_quotas (
  candidate_id  uuid PRIMARY KEY,
  active_count  int NOT NULL DEFAULT 0 CHECK (active_count >= 0)
);

CREATE TABLE audit_entries (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  actor_id     uuid NOT NULL,
  action       text NOT NULL,             -- STAGE_CHANGED, NOTE_ADDED, DECISION_MADE
  entity_type  text NOT NULL,
  entity_id    uuid NOT NULL,
  before       jsonb,
  after        jsonb,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ix_audit_entries_entity ON audit_entries (entity_type, entity_id, created_at);
```

| Decision | Reason |
| --- | --- |
| `job_replica` | Self-contained apply: eligibility checked locally, no call to Job |
| `source_version` | Upsert only newer events: `ON CONFLICT (job_id) DO UPDATE … WHERE job_replica.source_version < EXCLUDED.source_version` |
| FK `applications.job_id → job_replica` | Legitimate: the replica is a local table |
| `UNIQUE (candidate_id, job_id)` | Final guard against duplicates under races (409). Business rule: no reapplying to the same job. If reapplying after withdrawal is ever allowed, replace with a partial unique index `WHERE status <> 'WITHDRAWN'`. |
| `application_quotas` + `FOR UPDATE` | Counting rows can't be locked (phantom rows); one quota row can. `CHECK (active_count >= 0)` catches decrement bugs. |
| `candidate_name` snapshot | Recruiter board in one query; snapshot at apply time is acceptable for display |
| Board index `(job_id, current_stage, score DESC)` | Serves filter and sort of the main recruiter query |
| `version` | Optimistic lock for recruiter edits (two recruiters moving the same application) |
| History and audit append-only, `bigint` keys | Internal, high-volume, never updated |
| Partitioning (later) | `application_stage_history` and `audit_entries` by month once they reach tens of millions of rows |

Plus `outbox` and `processed_events` (E.10). Idempotency-Key responses live in Redis (`idem:{user_id}:{key}`, 24 h TTL), not in Postgres.

## E.8 Notification (PostgreSQL, schema `notification`)

Design v3.0: templates are FILES (`services/notification/app/templates/<CODE>.txt`, subject on the first line), not a
table; every notification is stored twice, as an in-app row and as an email row, in ONE transaction of the Kafka
consumer (key `<event_id>:<template>`, so a redelivered event creates nothing new).

```sql
CREATE TABLE notification_log (            -- one email
  id                uuid PRIMARY KEY,
  notification_key  text NOT NULL UNIQUE,  -- event_id + ':' + template code
  recipient         text NOT NULL,
  template_code     text NOT NULL,         -- a file in app/templates/
  payload           jsonb NOT NULL,        -- template variables
  status            email_status NOT NULL DEFAULT 'QUEUED',  -- ENUM ('QUEUED','SENT','FAILED')
  attempts          int NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  last_error        text,
  next_attempt_at   timestamptz NOT NULL DEFAULT now(),      -- backoff: 5 s doubling to 5 min
  created_at        timestamptz NOT NULL DEFAULT now(),
  sent_at           timestamptz
);
CREATE INDEX ix_notification_log_status_created ON notification_log (status, created_at);
CREATE INDEX ix_notification_log_due ON notification_log (next_attempt_at) WHERE status = 'QUEUED';

CREATE TABLE in_app_notifications (        -- what GET /notifications lists
  id                uuid PRIMARY KEY,
  notification_key  text NOT NULL UNIQUE,  -- same key as the email
  user_id           uuid NOT NULL,
  template_code     text NOT NULL,
  title             text NOT NULL,
  body              text NOT NULL,
  link              jsonb NOT NULL DEFAULT '{}',   -- e.g. {"application_id": ...}
  created_at        timestamptz NOT NULL DEFAULT now(),
  read_at           timestamptz
);
CREATE INDEX ix_in_app_notifications_user_created ON in_app_notifications (user_id, created_at DESC, id DESC);
CREATE INDEX ix_in_app_notifications_unread ON in_app_notifications (user_id) WHERE read_at IS NULL;
-- + outbox (SystemFailure when an email gives up) and processed_events (E.10)
```

`notification_key` unique makes each notification idempotent at the database level. The sender picks QUEUED rows
whose `next_attempt_at` has passed (`FOR UPDATE SKIP LOCKED`); after 6 attempts the row is FAILED and a
SystemFailure event goes out. After commit, the consumer publishes the new in-app row on Redis channel
`notifications:{user_id}` (E.13), which every open SSE stream of that user listens to. Retention: delete SENT
emails after 90 days.

## E.9 Analytics (PostgreSQL + TimescaleDB, schema `analytics` + Redis cache)

Design v3.0: Analytics keeps only the FACTS (the Kafka events it consumes) and computes every metric from them per
request (cached 10 s). The v2.x projection tables (counters, per-job and per-candidate counts, timeline,
published jobs) are dropped (migration 0005).

```sql
-- One row per consumed event. Consumer group `analytics` inserts it in the same transaction as processed_events
CREATE TABLE facts (
  fact_id     text NOT NULL,                   -- the event's event_id
  kind        fact_kind NOT NULL,              -- ENUM ('UserRegistered','RoleGranted','RoleRevoked',
                -- 'JobReady','JobPublishFailed','ApplicationSubmitted','ApplicationStageChanged',
                -- 'ApplicationDecisionMade','CandidateScored','SystemFailure','AssistantQueryCompleted')
  occurred_at timestamptz NOT NULL,            -- the event's occurred_at
  data        jsonb NOT NULL,                  -- only the fields the metrics need (ids, a title, a stage)
  recorded_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (fact_id, occurred_at)           -- a hypertable's unique keys must contain the time column
);
CREATE INDEX ix_facts_kind_occurred_at ON facts (kind, occurred_at);
SELECT timescaledb.create_hypertable('facts', timescaledb.by_range('occurred_at', INTERVAL '30 days'));

-- Continuous aggregates (materialized_only = false: rows newer than the last refresh are added live).
-- Policy: refresh everything older than 1 hour, every hour
CREATE MATERIALIZED VIEW applications_daily WITH (timescaledb.continuous) AS
  SELECT time_bucket('1 day', occurred_at) AS day, count(*) FROM facts
  WHERE kind = 'ApplicationSubmitted' GROUP BY 1;
CREATE MATERIALIZED VIEW failures_daily WITH (timescaledb.continuous) AS      -- by source
  SELECT time_bucket('1 day', occurred_at) AS day,
         CASE WHEN kind = 'JobPublishFailed' THEN 'job_publishing_workflow' ELSE data->>'source' END AS source,
         count(*) FROM facts WHERE kind IN ('SystemFailure', 'JobPublishFailed') GROUP BY 1, 2;
CREATE MATERIALIZED VIEW ai_usage_daily WITH (timescaledb.continuous) AS      -- by role and intent
  SELECT time_bucket('1 day', occurred_at) AS day, data->>'role' AS role, data->>'intent' AS intent, count(*)
  FROM facts WHERE kind = 'AssistantQueryCompleted' GROUP BY 1, 2, 3;
-- + processed_events (E.10)
```

Every other metric (totals, most applied jobs, application-to-interview rate, average days to hire, applications
per candidate) is a query over `facts` in `app/repositories/metrics.py`. The extension lives in schema `timescaledb`
and is created by the one-shot `postgres-extensions` container (`infra/postgres/extensions.sql`, superuser);
the Postgres image is `smarthire-postgres:16-timescale` (`infra/postgres/Dockerfile`). Rebuilding: reset the
`analytics` group's offsets and re-read the fact topics (kept forever, E.10); `python -m app.cli refresh`
refreshes the aggregates at once.

## E.10 Shared tables (every PostgreSQL service that publishes or consumes)

> **Back in design v3.0 (Phase 18).** Removed in v2.0, restored for Kafka. `outbox` in identity, job, candidate, application and notification (the activity writes its event in its own transaction; chassis `add_outbox_event` / `add_outbox_event_once` for fixed event ids); `processed_events` in the consumers, analytics and notification. Scoring and ai_assistant use the Mongo outbox (E.11). Migrations: identity 0009, job/candidate 0006, application 0004, analytics 0005, notification 0004.

```sql
CREATE TABLE outbox (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id      uuid NOT NULL UNIQUE,
  topic         text NOT NULL,
  message_key   text NOT NULL,
  event_type    text NOT NULL,
  payload       jsonb NOT NULL,
  headers       jsonb NOT NULL DEFAULT '{}',   -- trace context
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);
CREATE INDEX ix_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
  consumer_name  text NOT NULL,
  event_id       uuid NOT NULL,
  processed_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_name, event_id)
);
```

| Decision | Reason |
| --- | --- |
| Partial index on unpublished rows | The relay query stays fast however large the table grows |
| Composite primary key on `processed_events` | The idempotency check itself: duplicate insert = already processed |
| Outbox retention | Delete published rows older than 7 days (daily job) |
| `processed_events` retention | 30 days: longer than any realistic redelivery. History topics are kept forever (read models are rebuilt by replaying them), so redelivery is bounded by committed consumer offsets, which the broker keeps for a year (`offsets.retention.minutes`) |
| Kafka topic retention | Fact topics (`identity.users`, `jobs.lifecycle`, `applications.lifecycle`, `scoring.results`, `system.failures`, `assistant.usage`): forever. Every `.dlq`: 7 days |

## E.11 MongoDB collections

**Job Enrichment — `structured_jobs`**
```js
{ _id: "<job_id>:<version>", job_id, version,
  skills: [...], keywords: [...],
  sections: { requirements: [...], responsibilities: [...], benefits: [...] },
  created_at }
// indexes: { job_id: 1, version: -1 }; text index on keywords and sections
```

**Scoring — `scores`**
```js
{ _id: "<application_id>", job_id, candidate_id,
  score, rule_score, semantic_score,
  breakdown: { matched_skills: [...], missing_skills: [...], experience_match },
  scored_at }
// indexes: { job_id: 1, score: -1 }
```

**AI Assistant — `conversations`, `messages`, `assistant_jobs`**
```js
conversations:  { _id, user_id, role, agent, title, created_at, updated_at }
messages:       { _id, conversation_id, sender, content, tokens_in, tokens_out, created_at }
assistant_jobs: { _id, user_id, kind, params, status, progress, result, created_at, finished_at }
// indexes: conversations { user_id: 1, updated_at: -1 }; messages { conversation_id: 1, created_at: 1 };
//          assistant_jobs { user_id: 1, created_at: -1 }
```

**Shared in Mongo services:** an `outbox` collection with the same fields as E.10 and an index on `{ published_at: 1 }`, and a `processed_events` collection with a unique index on `{ consumer_name: 1, event_id: 1 }`.

| Decision | Reason |
| --- | --- |
| Deterministic `_id` | Upserts are idempotent: a Temporal retry rewrites the same document |
| Messages in their own collection | Avoids unbounded arrays and the 16 MB document limit |
| Indexes match read paths | Conversation list by user, messages in order, jobs by user |

## E.12 Qdrant (Semantic Index)

| Collection | Point ID | Payload | Payload indexes |
| --- | --- | --- | --- |
| `jobs` | uuid5 of `("job", job_id, version)` | job_id, version, recruiter_id, status (READY/CLOSED), title, skills, text | job_id, recruiter_id, status |
| `resumes` | uuid5 of `("resume", resume_id, chunk_no)`: one point per chunk | candidate_id, resume_id, chunk_no, uploaded_ms, text | candidate_id |

Vector size must match the embedding model (384 for all-MiniLM-L6-v2), with COSINE distance. Point ids are DERIVED from the data, so a repeated workflow step overwrites a point instead of adding one. Only the newest version of a job and the newest resume of a candidate are kept, and deletes use `<` (older) filters so out-of-order steps never remove newer data. Every search carries a filter chosen by the service (READY jobs; the token's `candidate_id`; a job's applicants from Application): the payload indexes keep those filters fast and enforce data isolation.

## E.13 Redis keys

One Redis. A key is shared only where its writer and readers are listed. Redis now holds login sessions, so it runs with an append-only file (`--appendonly yes --appendfsync everysec`: at most about one second lost on a crash) and `noeviction` (keys are never dropped to free memory).

| Key pattern | Written by | Read by | Holds | TTL |
| --- | --- | --- | --- | --- |
| `identity:session:{sid}` | Identity | Identity | Hash: `user_id`, `secret_hash` (SHA-256 of the current refresh secret), `user_agent`, `created_at` | 14 days, renewed on every refresh |
| `identity:user_sessions:{user_id}` | Identity | Identity | Set of the user's session ids (logout-all, suspension) | 14 days, renewed |
| `denylist:{jti}` | Identity | Gateway, every service | One revoked access token | Access-token lifetime (15 min) |
| `revoked_before:{user_id}` | Identity | Gateway, every service | Unix second; this user's access tokens issued at or before it are rejected | 15 min + 60 s |
| `login_fail:{email}` / `login_fail_ip:{ip}` | Identity | Identity | Failed-login counters | 15 min |
| `idem:{user_id}:{key}` | Application | Application | Result of an `Idempotency-Key` request | 24 h |
| `metrics:dashboard` | Analytics | Analytics | Cached metrics response | 10 s |
| `notifications:{user_id}` (pub/sub channel, not a key) | Notification consumer | Notification SSE streams (any replica) | A new in-app notification, pushed after commit | none (nothing stored) |
| `plugin-limit-count:*` | Gateway | Gateway | Rate-limit counters | 1 min |

Refresh token format: the cookie holds `{sid}.{secret}`. Refresh runs ONE Lua script: no session -> invalid; secret hash matches -> store the new hash and renew the TTL; mismatch -> an old secret was replayed (reuse), so the session is deleted.

## E.14 Scheduled maintenance jobs

| Job | Service | Frequency |
| --- | --- | --- |
| Delete published outbox rows older than 7 days | All publishers | Daily |
| Delete processed_events older than 30 days | All consumers | Daily |
| Delete SENT notification_log rows older than 90 days | Notification | Weekly |
| Delete published Mongo outbox documents older than 7 days | Scoring, AI assistant | Daily |

They run inside each service (chassis `retention.py`, `app/maintenance.py`); run one now with
`docker compose exec <svc> python -m app.maintenance`.

# Appendix F — Architecture decisions (week-1 review)

## F.1 API composition: BFF + replicas, never the gateway
| Option | Verdict |
| --- | --- |
| Gateway joins data | **No.** Puts business logic (which fields, how to merge, what to do on partial failure) into infrastructure, couples the gateway to every service's schema, and rules out stock gateways. |
| BFF service (`bff_web`) | **Yes, for screens that need several services and fresh data.** Ordinary, testable code; forwards the user's token so services still enforce permissions. |
| Local replicas (CQRS) | **Yes, for hot paths.** E.g. Application keeps `job_replica` and a `candidate_name` snapshot so the recruiter board is one query. |

## F.2 Kafka vs Temporal
| | Temporal (orchestration) | Kafka (choreography) |
| --- | --- | --- |
| Use when | A process with an owner must finish or compensate: ordered steps, retries, timeouts, rollback | A fact happened; any number of independent consumers react; nobody waits |
| Examples | Job publishing saga; application processing; long AI jobs | UserRegistered → candidate profile; notifications; analytics; replicas; semantic indexing |
| Debugging | Temporal UI by workflow ID: every step, input/output, retries, current step, error | Traces (event_id + trace context), consumer lag, DLQ, processed_events |
| Key metrics | Started/completed/failed per type, activity retries, schedule-to-start latency, duration | Consumer lag, DLQ size, outbox backlog, throughput |

Rule of thumb: if you'd need to answer "which step is this process on, and why?", use Temporal. If you're announcing something others may care about, use Kafka. They chain: an outbox event on Kafka can start a workflow (`JobPublishRequested`). One OpenTelemetry trace ID links both.

## F.3 Token revocation: who writes, who enforces
1. Admin calls Identity: `POST /auth/revoke/{jti}` (one token), or suspends a user / the user does logout-all.
2. **Identity is the only writer:** `denylist:{jti}` and `revoked_before:{user_id}` in Redis, TTL = access-token lifetime.
3. **The gateway enforces at the edge:** after verifying the signature locally (JWKS, no call to Identity) it checks Redis; a revoked token gets 401 at the gateway and never reaches any service.
4. **Services check again** (chassis `verify_token`), for traffic that bypasses the gateway (rule 7).
5. Redis unavailable → 503 at both layers (fail closed).
6. Refresh sessions live in Redis (E.13). Logout, logout-all, suspension and reuse detection delete them, so a revoked session can't mint new access tokens. This never depends on the access-token keys above, which expire after about 15 minutes.

## F.4 Gateway product
Apache APISIX (open source, Apache 2.0), standalone mode with YAML config in git. Chosen because its open-source edition verifies JWTs against a JWKS endpoint (`openid-connect`, `bearer_only`, `use_jwks`), shares rate-limit counters in Redis (`limit-count`, `policy: redis`), supports custom Lua plugins (denylist), request IDs, path rewriting and SSE. Alternatives considered: Kong OSS (JWT plugin needs manually uploaded keys; JWKS requires the paid OIDC plugin), Traefik (no built-in JWT verification; needs ForwardAuth to a verifier service), Envoy (capable but verbose, separate rate-limit service). Plugin behaviour differs between APISIX versions: pin the version and verify in the Step 4.1 spike.

## F.5 AI Assistant: online vs offline
- **Online:** interactive questions, streamed over SSE; only retrieval at question time; strict timeout and circuit breaker.
- **Offline (background):** long jobs return 202 + job id and run as Temporal workflows in batches.
- **Offline (prepared ahead):** embeddings are computed when jobs/resumes change (Phase 15), not when someone asks.
- **Degraded:** LLM provider down → breaker opens, 503 with a clear message, non-LLM fallbacks where possible; hiring flows never depend on the LLM.

## F.6 Review 1: roles as data, one source for a person's name (design v1.1)
- **Roles as data.** `roles` + `user_roles` replace `users.role`. One account can hold several roles; ADMIN is never self-assigned. JWTs carry a `roles` array and a `name` claim; every role check is "X in roles".
- **Name and employer on the user.** `users.full_name` (required) and `users.current_company`; `recruiter_profiles` and `candidates.full_name` are removed. Application snapshots `candidate_name` from the token's `name` claim at apply time.
- **Conflict rule.** Nobody can apply to a job they own (`job_replica.recruiter_id`): 403 `CANNOT_APPLY_TO_OWN_JOB`.
- **New Identity events** on `identity.users`: `RoleGranted {user_id, role, granted_by}`, `RoleRevoked {user_id, role, revoked_by}`, `UserProfileUpdated {user_id, changed}` (names of the changed fields, not their values). `UserRegistered` gains an optional `roles` array (its old `role` field stays, filled with the first role) so the schema change passes the BACKWARD check and old events still replay. No names in events (E.1 principle 10): no consumer needs them, Application takes the name from the token.
- **Kept.** The Identity outbox (Candidate and Analytics read its events).

## F.7 Refresh tokens in Redis, revocation by deleting the session (design v1.2)
- The `refresh_tokens` table is removed; each login is one Redis session (E.13). Authentication stays JWT: only where Identity records refresh tokens changes.
- **Rejected alternative:** deciding at refresh time by checking whether the presented access token is revoked. Access-token revocation records expire after about 15 minutes while refresh tokens live 14 days, so a revoked session would come back; and the client loses its in-memory access token on a page reload, when the cookie alone must restore the session.
- Consequence: Redis durability matters (append-only file, `noeviction`). If Redis is down, login and refresh return 503, as protected routes already do.
- Admin `POST /auth/revoke/{jti}` denylists that one access token; it does not end the refresh session.


# API walkthrough: the whole flow, request by request

Every public API call, in the order that tests the whole application end to end. Generated from
[`postman/SmartHire.postman_collection.json`](../postman/SmartHire.postman_collection.json) by
`make api-walkthrough`; do not edit by hand.

**Run it in Postman:** import the collection and use **Run collection** on folders 1-11, with a delay of
about 2500 ms between requests (publishing, resume parsing, indexing and scoring run in the background).
Folder 8 is Part B: semantic search and the AI assistant. Folder 9 (Review 2, design v3.0) is the in-app
notifications the earlier steps produced. Verified end to end with newman on 2026-12-03: folders 1-10,
53 requests, 36 assertions, 0 failures (`npx newman run postman/SmartHire.postman_collection.json
--working-dir postman --delay-request 2500`; `--working-dir` lets it find the sample resume).

**Before you start**

1. `make up`, then wait until `make ps` shows the services healthy.
2. Create an admin whose password matches the `password` variable (`ChangeMe123!`):
   `docker compose exec -it identity python -m app.cli create-admin admin@example.com`
3. Running it again? Change `candidateEmail` and `recruiterEmail` (an email registers only once: 409).
4. Optional: `ANTHROPIC_API_KEY=...` in `.env` for real assistant answers. Without it the assistant answers
   503 `LLM_UNAVAILABLE` (the requests accept that), and score explanations still work without the model.

**How to read the steps**

- Paths are relative to the gateway, `http://localhost:8000`. Values in `{{double braces}}` are collection
  variables, saved by earlier steps ("Saves").
- "Token" is the `Authorization: Bearer ...` header. Refresh and logout use the `refresh_token` cookie
  that login sets (path `/api/identity/auth`); Postman keeps it automatically, with curl use a cookie jar
  (`-c jar -b jar`). A refresh uses the cookie of the most recent login.
- Every error has the shape `{"error": {"code", "message", "request_id", "details?"}}`.

**Where to watch** the background work: Temporal UI http://localhost:8088 (workflows), Mailpit http://localhost:8025 (emails), Jaeger http://localhost:16686
(traces), Grafana http://localhost:3001 (dashboards), Qdrant http://localhost:6333/dashboard (vectors).

## 1 Auth

### 1. Register (candidate)

`POST /api/identity/auth/register` · Token: none

```json
{
  "email": "{{candidateEmail}}",
  "password": "{{password}}",
  "full_name": "Ali Khan",
  "roles": [
    "CANDIDATE"
  ]
}
```

> Role: public (no token). Body: `full_name` (required), `current_company` (optional), `roles` (one or both of CANDIDATE, RECRUITER; never ADMIN).
> Success: 201 Created, body `{id, full_name, current_company, roles, ...}`. Saves `id` into `candidateId`.
> The pre-request script makes a fresh `candidateEmail` each run.

Saves: `candidateId`

### 2. Register (recruiter)

`POST /api/identity/auth/register` · Token: none

```json
{
  "email": "{{recruiterEmail}}",
  "password": "{{password}}",
  "full_name": "Jane Recruiter",
  "current_company": "Acme",
  "roles": [
    "RECRUITER"
  ]
}
```

> Role: public (no token). Same body as any registration: `full_name`, optional `current_company` (current employer), `roles`.
> Success: 201 Created.
> The pre-request script makes a fresh `recruiterEmail` each run.

### 3. Login (candidate)

`POST /api/identity/auth/login` · Token: none

```json
{
  "email": "{{candidateEmail}}",
  "password": "{{password}}"
}
```

> Role: public (no token). Rate limit: 30/min per IP.
> Success: 200 OK, body `{access_token, ...}` and sets the httpOnly, Secure `refresh_token` cookie (path `/api/identity/auth`). Saves `access_token` into `candidateToken`.

Saves: `candidateToken`

### 4. Login (recruiter)

`POST /api/identity/auth/login` · Token: none

```json
{
  "email": "{{recruiterEmail}}",
  "password": "{{password}}"
}
```

> Role: public (no token). Rate limit: 30/min per IP.
> Success: 200 OK, body `{access_token, ...}` and sets the httpOnly, Secure `refresh_token` cookie (path `/api/identity/auth`). Saves `access_token` into `recruiterToken`.

Saves: `recruiterToken`

### 5. Refresh access token

`POST /api/identity/auth/refresh` · Token: none

> Role: public; authenticated by the httpOnly, Secure `refresh_token` cookie (path `/api/identity/auth`) set by Login. Postman's cookie jar keeps and sends it automatically; the cookie belongs to the most recent Login.
> Success: 200 OK, new `access_token`.

### 6. Get current user

`GET /api/identity/users/me` · Token: candidate token

> Role: any authenticated user (uses `candidateToken`).
> Success: 200 OK.

### 7. Update my name or employer

`PATCH /api/identity/users/me` · Token: candidate token

```json
{
  "full_name": "Ali Khan",
  "current_company": "Freelance"
}
```

> Role: any authenticated user (uses `candidateToken`). Send only the fields to change; `current_company: null` clears it.
> Success: 200 OK; emits `UserProfileUpdated` (field names only). The token's `name` claim changes on the next refresh.

### 8. Recruiter adds the CANDIDATE role

`POST /api/identity/users/me/roles` · Token: recruiter token

```json
{
  "role": "CANDIDATE"
}
```

> Role: any authenticated user (uses `recruiterToken`). Adds CANDIDATE or RECRUITER to my own account (never ADMIN).
> Success: 201 Created (409 ROLE_ALREADY_HELD on a second run). Emits `RoleGranted`; Candidate creates the profile. Then run the next request: the current token does not have the new role yet.

### 9. Refresh recruiter token (after adding a role)

`POST /api/identity/auth/refresh` · Token: none

> Role: public; uses the refresh cookie of the MOST RECENT login, so run "Login (recruiter)" before "Recruiter adds the CANDIDATE role".
> Success: 200 OK. Saves `access_token` into `recruiterToken`; its `roles` claim now lists CANDIDATE and RECRUITER.

Saves: `recruiterToken`

### 10. JWKS

`GET /api/identity/.well-known/jwks.json` · Token: none

> Role: public (no token). Identity's public signing keys.
> Success: 200 OK.

### 11. OpenID configuration

`GET /api/identity/.well-known/openid-configuration` · Token: none

> Role: public (no token).
> Success: 200 OK.

## 2 Jobs (recruiter)

### 12. Create job

`POST /api/jobs` · Token: recruiter token

```json
{
  "title": "Senior Backend Engineer",
  "description": "Build and operate Python microservices.",
  "location": "Islamabad",
  "employment_type": "FULL_TIME",
  "required_skills": [
    "python",
    "fastapi",
    "postgresql"
  ],
  "eligibility_rules": {
    "min_experience_years": 2
  },
  "application_limit": 100,
  "deadline": "{{deadline}}",
  "stages": [
    "Screening",
    "Interview",
    "Offer"
  ]
}
```

> Role: RECRUITER.
> Success: 201 Created, job in status DRAFT. Saves `id` into `jobId`.

Saves: `jobId`, `jobVersion`

### 13. List my jobs

`GET /api/jobs?mine=true` · Token: recruiter token

> Role: RECRUITER (`mine=true` returns the recruiter's own jobs, including drafts).
> Success: 200 OK, `{items, next_cursor}`.

### 14. Get job

`GET /api/jobs/{{jobId}}` · Token: recruiter token

> Role: public for READY/CLOSED jobs; owner otherwise (uses `recruiterToken`).
> Success: 200 OK.

Saves: `jobVersion`

### 15. Update job

`PUT /api/jobs/{{jobId}}` · Token: recruiter token

```json
{
  "title": "Senior Backend Engineer",
  "description": "Build and operate Python microservices with Kafka.",
  "location": "Islamabad",
  "employment_type": "FULL_TIME",
  "required_skills": [
    "python",
    "fastapi",
    "postgresql"
  ],
  "eligibility_rules": {
    "min_experience_years": 2
  },
  "application_limit": 100,
  "deadline": "{{deadline}}",
  "stages": [
    "Screening",
    "Interview",
    "Offer"
  ],
  "version": {{jobVersion}}
}
```

> Role: RECRUITER (owner). Same body as Create plus `version` (optimistic lock).
> Success: 200 OK.
> `version` comes from `jobVersion` (saved by Create job / Get job / Update job): run Get job first if the job changed since.

Saves: `jobVersion`

### 16. Publish job

`POST /api/jobs/{{jobId}}/publish` · Token: recruiter token

> Role: RECRUITER (owner).
> Success: 202 Accepted; status PROCESSING, then READY when the publishing workflow completes.

### 17. List jobs (public)

`GET /api/jobs` · Token: none

> Role: public (no token).
> Success: 200 OK, `{items, next_cursor}`.

## 3 Candidate profile & resume

### 18. Get my profile

`GET /api/candidates/me` · Token: candidate token

> Role: CANDIDATE.
> Success: 200 OK.

### 19. Update my profile

`PUT /api/candidates/me` · Token: candidate token

```json
{
  "headline": "Backend developer",
  "skills": [
    "python",
    "fastapi",
    "postgresql"
  ],
  "experience_years": 3,
  "education": [
    {
      "institution": "NUST",
      "degree": "BS",
      "field": "Computer Science",
      "start_year": 2017,
      "end_year": 2021
    }
  ]
}
```

> Role: CANDIDATE.
> Success: 200 OK.
> No `full_name` here: the name lives in Identity (PATCH /identity/users/me).

### 20. Upload resume

`POST /api/candidates/me/resumes` · Token: candidate token

Body (form-data): `file` = files/Ali_Khan_Sample_Resume.pdf

> Role: CANDIDATE. form-data field `file` (PDF or DOCX, max 5 MB).
> Success: 202 Accepted; the resume is parsed in the background.
> The file is `postman/files/Ali_Khan_Sample_Resume.pdf` (fictional). If Postman can't find it, pick it again in the Body tab, or set Settings > Working directory to the repo's `postman/` folder.

### 21. List my resumes

`GET /api/candidates/me/resumes` · Token: candidate token

> Role: CANDIDATE.
> Success: 200 OK.

### 22. Get candidate

`GET /api/candidates/{{candidateId}}` · Token: candidate token

> Role: the candidate themselves, RECRUITER, or ADMIN (uses `candidateToken`).
> Success: 200 OK.

### 23. Get resume download link

`GET /api/candidates/{{candidateId}}/resume/link` · Token: candidate token

> Role: the candidate themselves, RECRUITER, or ADMIN (uses `candidateToken`).
> Success: 200 OK, `{url, expires_in}` (presigned URL, valid 5 minutes).

## 4 Applications (candidate)

### 24. Apply

`POST /api/applications` · Token: candidate token

Headers: `Idempotency-Key: {{idempotencyKey}}`

```json
{
  "job_id": "{{jobId}}"
}
```

> Role: CANDIDATE. Header `Idempotency-Key` required; the pre-request script generates a fresh `{{$guid}}` and stores it in `idempotencyKey`.
> Success: 202 Accepted. Saves `id` into `applicationId`.

Saves: `applicationId`, `applicationVersion`

### 25. Apply again (same key)

`POST /api/applications` · Token: candidate token

Headers: `Idempotency-Key: {{idempotencyKey}}`

```json
{
  "job_id": "{{jobId}}"
}
```

> Role: CANDIDATE. Reuses the first Apply request's `Idempotency-Key` (stored in `idempotencyKey` by that request's pre-request script) instead of generating a new one. The service returns the same application as the first call.
> Success: 202 Accepted (same response as the first Apply).

### 26. Apply to my own job (blocked)

`POST /api/applications` · Token: recruiter token

Headers: `Idempotency-Key: {{idempotencyKey}}`

```json
{
  "job_id": "{{jobId}}"
}
```

> Role: CANDIDATE, but uses `recruiterToken` after "Recruiter adds the CANDIDATE role" + "Refresh recruiter token": the recruiter now holds CANDIDATE and tries to apply to `jobId`, which they posted.
> Expected: 403 `CANNOT_APPLY_TO_OWN_JOB`.

### 27. List my applications

`GET /api/applications/me` · Token: candidate token

> Role: CANDIDATE.
> Success: 200 OK.

### 28. Get application

`GET /api/applications/{{applicationId}}` · Token: candidate token

> Role: the applicant or the job owner (uses `candidateToken`).
> Success: 200 OK, includes stage history.

Saves: `applicationVersion`

## 5 Applications (recruiter)

### 29. Recruiter board

`GET /api/jobs/{{jobId}}/applications` · Token: recruiter token

> Role: RECRUITER (job owner). Routed by the gateway to the Application service.
> Success: 200 OK.

### 30. Change stage

`PATCH /api/applications/{{applicationId}}/stage` · Token: recruiter token

```json
{
  "to_stage": "Interview",
  "version": {{applicationVersion}},
  "reason": "Strong skills match"
}
```

> Role: RECRUITER (job owner). `version` is the optimistic lock.
> Success: 200 OK.
> `version` comes from `applicationVersion`: run Get application first (scoring moves the application to SCREENING, which changes its version).

Saves: `applicationVersion`

### 31. Add note

`POST /api/applications/{{applicationId}}/notes` · Token: recruiter token

```json
{
  "body": "Good communication in the first call."
}
```

> Role: RECRUITER (job owner).
> Success: 201 Created.

### 32. Make decision

`POST /api/applications/{{applicationId}}/decision` · Token: recruiter token

```json
{
  "decision": "HIRED",
  "version": {{applicationVersion}},
  "reason": "Passed all stages"
}
```

> Role: RECRUITER (job owner). `decision` is HIRED or REJECTED; `version` is the optimistic lock.
> Success: 200 OK.
> `version` comes from `applicationVersion`: run Get application first (scoring moves the application to SCREENING, which changes its version).

## 6 BFF screens

### 33. Application detail screen

`GET /api/bff/applications/{{applicationId}}` · Token: recruiter token

> Role: the applicant or the job owner (uses `recruiterToken`).
> Success: 200 OK, `{application, candidate, score, resume_download, degraded: [..]}`.

### 34. Recruiter dashboard

`GET /api/bff/recruiter/dashboard` · Token: recruiter token

> Role: RECRUITER.
> Success: 200 OK, `{jobs, metrics, degraded}`.

## 7 Analytics

### 35. Metrics

`GET /api/analytics/metrics` · Token: recruiter token

> Role: RECRUITER or ADMIN (uses `recruiterToken`).
> Success: 200 OK.

## 8 Search & AI assistant (Part B)

Phase 15 (semantic index) and Phase 16 (AI assistant). Run after folders 1-7: the job, the resume and the application exist. Assistant answers stream as Server-Sent Events (`event: start`, `token`..., `done`); Postman shows the raw stream. Without `ANTHROPIC_API_KEY` the assistant answers 503 LLM_UNAVAILABLE, except score explanations (answered from the Scoring breakdown).

### 36. Rank my applicants by meaning

`POST /api/semantic/search` · Token: recruiter token

```json
{
  "job_id": "{{jobId}}",
  "limit": 10
}
```

> Role: RECRUITER (job owner; another recruiter gets 404 from Application, passed on). Body: `job_id`, optional `query` (rank by free text instead of the job), `limit` (1-50).
> Success: 200 OK, `{items: [{candidate_id, application_id, candidate_name, similarity, matching_text}]}`.

### 37. Rank my applicants by a question

`POST /api/semantic/search` · Token: recruiter token

```json
{
  "job_id": "{{jobId}}",
  "query": "backend developer with Python and Docker",
  "limit": 5
}
```

> Role: RECRUITER. The same ranking, by the meaning of a free-text query.
> Success: 200 OK.

### 38. Retrieve published jobs by meaning

`POST /api/semantic/retrieve` · Token: candidate token

```json
{
  "collection": "jobs",
  "query": "Python backend role",
  "limit": 5
}
```

> Role: any signed-in user. `collection: jobs` searches READY jobs only (public data). Context source for the assistant.
> Success: 200 OK, `{items: [{job_id, title, score, text}]}`.

### 39. Retrieve my own resume text

`POST /api/semantic/retrieve` · Token: candidate token

```json
{
  "collection": "resumes",
  "query": "Python FastAPI experience",
  "limit": 3
}
```

> Role: CANDIDATE. `collection: resumes` is filtered to the TOKEN's candidate: nobody can read another candidate's resume.
> Success: 200 OK, chunks of the caller's own active resume.

### 40. Retrieve resumes as the recruiter (own only)

`POST /api/semantic/retrieve` · Token: recruiter token

```json
{
  "collection": "resumes",
  "query": "Python",
  "limit": 3
}
```

> Role: the recruiter, who also took the CANDIDATE role in folder 1. Resume text is filtered to the TOKEN's own candidate id, so they get only their own (they have none): never the applicant's. A user with no CANDIDATE role gets 403; recruiters rank applicants with `/semantic/search`.
> Success: 200 OK, `items: []`.

### 41. Ask the candidate assistant (fit check)

`POST /api/assistant/candidate` · Token: candidate token

```json
{
  "message": "Am I a good fit for this job?",
  "job_id": "{{jobId}}"
}
```

> Role: CANDIDATE. Body: `message`, optional `job_id`, `application_id`, `conversation_id` (continue a conversation). Uses only public job data and the candidate's own data.
> Success: 200 `text/event-stream` (start, token..., done); 503 LLM_UNAVAILABLE before streaming if the model is down or no API key is set.

### 42. Ask the recruiter assistant (explain a score)

`POST /api/assistant/recruiter` · Token: recruiter token

```json
{
  "message": "Why was this candidate ranked like this?",
  "application_id": "{{applicationId}}"
}
```

> Role: RECRUITER. Score explanations work even without the model: they are built from the Scoring breakdown (`done` carries `degraded: true`).
> Success: 200 `text/event-stream`.

### 43. My assistant conversations

`GET /api/assistant/conversations` · Token: recruiter token

> Role: any signed-in user; own conversations only, newest first.
> Success: 200 OK, `{items: [{id, agent, title, updated_at}]}`.

### 44. Rank all applicants in the background

`POST /api/assistant/jobs` · Token: recruiter token

```json
{
  "kind": "rank_applicants",
  "job_id": "{{jobId}}"
}
```

> Role: RECRUITER (job owner). Starts the orchestrator's AssistantRankingWorkflow (batches of 25). Saves `id` into `assistantJobId`.
> Success: 202 Accepted, `{id, status: RUNNING}`.

Saves: `assistantJobId`

### 45. Background ranking result

`GET /api/assistant/jobs/{{assistantJobId}}` · Token: recruiter token

> Role: the recruiter who started it. `status` RUNNING, SUCCEEDED or FAILED; `progress {done, total}`; `result {ranking, summary}` (summary null without the model).
> Success: 200 OK.

## 9 Notifications (Review 2)

Design v3.0: every event that means something to a user becomes an in-app notification (and an email). Run after folders 4-5: the candidate has notifications for the apply, the stage change and the decision. Live push: `GET /notifications/stream` (SSE; use curl -N, Postman shows it only once it closes).

### 46. My notifications

`GET /api/notifications?limit=20` · Token: candidate token

> Role: any signed-in user, own notifications only. Newest first, with `unread_count` and `next_cursor`.
> Success: 200 OK. Saves the newest id into `notificationId`.

Saves: `notificationId`

### 47. Unread count

`GET /api/notifications/unread-count` · Token: candidate token

> Role: any signed-in user.
> Success: 200 OK.

### 48. Mark one as read

`POST /api/notifications/{{notificationId}}/read` · Token: candidate token

> Role: the notification's owner (anyone else: 404).
> Success: 200 OK with `read_at` set.

### 49. Mark all as read

`POST /api/notifications/read-all` · Token: candidate token

> Role: any signed-in user.
> Success: 200 OK with `marked_read`.

## 10 Wrap up (run last)

Ends the demo: close the job, try to withdraw, log out. Run after folders 1-8.

### 50. Close job

`POST /api/jobs/{{jobId}}/close` · Token: recruiter token

> Role: RECRUITER (owner). Success: 200 OK. Applications still SUBMITTED are closed; ones the recruiter already acted on keep their state.

### 51. Withdraw application

`POST /api/applications/{{applicationId}}/withdraw` · Token: candidate token

> Role: CANDIDATE (the applicant). Success: 200 OK while the application is active. In a full run the recruiter has already made a decision (folder 5), so this returns 409: a HIRED/REJECTED application is final.

### 52. Logout all sessions

`POST /api/identity/auth/logout-all` · Token: candidate token

> Role: any authenticated user (uses `candidateToken`). Revokes all sessions.
> Success: 204 No Content. Demo: run at the end.

### 53. Logout

`POST /api/identity/auth/logout` · Token: none

> Role: public; authenticated by the httpOnly, Secure `refresh_token` cookie (path `/api/identity/auth`) set by Login. Postman's cookie jar keeps and sends it automatically.
> Success: 204 No Content. Demo: run at the end.

## 11 Admin

### 54. Login (admin)

`POST /api/identity/auth/login` · Token: none

```json
{
  "email": "{{adminEmail}}",
  "password": "{{password}}"
}
```

> Role: public (no token). Admins can't self-register: create one first with `docker compose exec -it identity python -m app.cli create-admin admin@example.com` (same password as `password`, or edit it here).
> Success: 200 OK. Saves `access_token` into `adminToken`.

Saves: `adminToken`

### 55. Revoke access token (by jti)

`POST /api/identity/auth/revoke/:jti` · Token: admin token

> Role: ADMIN. Revokes ONE access token: the pre-request script takes the jti from `candidateToken`. Success: 204 No Content; that token now gets 401 at the gateway.

### 56. Suspend user

`POST /api/identity/users/{{candidateId}}/suspend` · Token: admin token

> Role: ADMIN. Uses `candidateId` (equal to the Identity user id) as the target.
> Success: 204 No Content.

### 57. Grant a role

`POST /api/identity/users/{{candidateId}}/roles` · Token: admin token

```json
{
  "role": "RECRUITER"
}
```

> Role: ADMIN. Grants any role (ADMIN included) to `candidateId`.
> Success: 201 Created (409 ROLE_ALREADY_HELD). Emits `RoleGranted`.

### 58. Revoke a role

`DELETE /api/identity/users/{{candidateId}}/roles/RECRUITER` · Token: admin token

> Role: ADMIN. Takes the role away and bumps `token_version` + sets `revoked_before`: the user's current tokens stop working everywhere; they log in again or refresh.
> Success: 204 No Content (404 ROLE_NOT_HELD; 409 LAST_ROLE if it is their only role). Emits `RoleRevoked`.

### 59. Notification templates

`GET /api/notifications/templates` · Token: admin token

> Role: ADMIN. The email / in-app templates (files in services/notification/app/templates/).
> Success: 200 OK.

## 12 Internal (service-to-service, NOT via gateway)

Direct service URLs inside the local environment. These endpoints are not exposed through the gateway and take no token.

Not part of the flow: these call services directly (not through the gateway), for debugging. Paths are full URLs.

### 60. Identity: user contact

`GET http://localhost:8001/internal/users/{{candidateId}}/contact` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token. Called by Notification.
> Success: 200 OK.

### 61. Candidate: resume for scoring

`GET http://localhost:8004/internal/candidates/{{candidateId}}/resume` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token. Called by Scoring.
> Success: 200 OK.

### 62. Job Enrichment: structured job

`GET http://localhost:8003/jobs/{{jobId}}/structured` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token.
> Success: 200 OK.

### 63. Job Enrichment: search jobs

`GET http://localhost:8003/search/jobs?q=python` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token.
> Success: 200 OK.

### 64. Scoring: score

`GET http://localhost:8006/scores/{{applicationId}}` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token. Called by the BFF.
> Success: 200 OK.

### 65. Application: board summary

`GET http://localhost:8005/jobs/{{jobId}}/applications/summary` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token. Called by the BFF. Application runs 2 replicas without a host port; call it from inside the Compose network.
> Success: 200 OK.

### 66. Semantic index: resume-to-job similarity

`GET http://localhost:8009/internal/similarity?job_id={{jobId}}&candidate_id={{candidateId}}` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token (a read, protected by the network). Called by Scoring.
> Success: 200 OK, `{similarity}` 0..1; 404 if the job or resume isn't indexed.

### 67. Candidate: resume text (for indexing)

`GET http://localhost:8004/internal/resumes/{{resumeId}}/text` · Token: none

> Internal service-to-service endpoint. Not exposed through the gateway; no token. Called by the semantic index's index_resume step.
> Success: 200 OK, `{resume_id, candidate_id, text}`; 404 unless the resume is PARSED.

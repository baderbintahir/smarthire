"""The HTTP API: who may call what, and that every search stays inside the caller's own data."""

import uuid

import httpx
from uuid6 import uuid7

JOB = str(uuid.uuid4())
RECRUITER, OTHER_RECRUITER = uuid.uuid4(), uuid.uuid4()
ALICE, BOB = str(uuid.uuid4()), str(uuid.uuid4())  # candidates
ALICE_RESUME, BOB_RESUME = str(uuid7()), str(uuid7())
RESUMES = {ALICE_RESUME: (ALICE, "Python FastAPI Postgres backend developer"),
           BOB_RESUME: (BOB, "Graphic designer Photoshop Illustrator")}


def fake_services(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if request.url.host == "candidate" and path.startswith("/internal/resumes/"):
        resume_id = path.split("/")[3]
        candidate_id, text = RESUMES[resume_id]
        return httpx.Response(200, json={"resume_id": resume_id, "candidate_id": candidate_id, "text": text})
    if request.url.host == "application" and path == f"/jobs/{JOB}/applications":
        if request.headers["Authorization"] != f"Bearer {fake_services.owner_token}":
            return httpx.Response(404, json={"error": {"code": "JOB_NOT_FOUND", "message": "Job not found"}})
        return httpx.Response(200, json={"items": [
            {"id": str(uuid.uuid4()), "candidate_id": c, "candidate_name": n} for c, n in ((ALICE, "Alice"), (BOB, "Bob"))]})
    return httpx.Response(404, json={"error": {"code": "NOT_FOUND", "message": "no"}})


def index_everything(client, service_tokens):
    body = {"recruiter_id": str(RECRUITER), "title": "Backend Engineer", "description": "Python FastAPI APIs",
            "required_skills": ["python", "fastapi"]}
    assert client.put(f"/internal/job-vectors/{JOB}/2", json=body,
                      headers=service_tokens.headers(idempotency_key="k1")).status_code == 200
    for n, resume_id in enumerate(RESUMES):
        response = client.put(f"/internal/resume-vectors/{resume_id}", headers=service_tokens.headers(idempotency_key=f"r{n}"))
        assert response.json()["chunks"] == 1


def test_steps_need_the_orchestrators_token(make_client, tokens):
    with make_client(fake_services) as client:
        assert client.put(f"/internal/resume-vectors/{ALICE_RESUME}").status_code == 401
        user_token = tokens.headers(role="ADMIN")  # a user's token is not the orchestrator's
        assert client.put(f"/internal/resume-vectors/{ALICE_RESUME}", headers=user_token).status_code == 401


def test_recruiter_ranks_their_applicants_by_meaning(make_client, tokens, service_tokens):
    owner = tokens.mint(role="RECRUITER", user_id=RECRUITER)
    fake_services.owner_token = owner
    with make_client(fake_services) as client:
        index_everything(client, service_tokens)
        found = client.post("/semantic/search", json={"job_id": JOB}, headers={"Authorization": f"Bearer {owner}"}).json()
        assert [i["candidate_name"] for i in found["items"]] == ["Alice", "Bob"]  # the Python dev first
        by_query = client.post("/semantic/search", json={"job_id": JOB, "query": "designer photoshop"},
                               headers={"Authorization": f"Bearer {owner}"}).json()
        assert by_query["items"][0]["candidate_name"] == "Bob"

        # Another recruiter: Application says 404, and so do we
        other = tokens.headers(role="RECRUITER", user_id=OTHER_RECRUITER)
        assert client.post("/semantic/search", json={"job_id": JOB}, headers=other).status_code == 404
        assert client.post("/semantic/search", json={"job_id": JOB}, headers=tokens.headers(role="CANDIDATE")).status_code == 403


def test_retrieve_never_crosses_into_other_peoples_data(make_client, tokens, service_tokens):
    fake_services.owner_token = "unused"
    with make_client(fake_services) as client:
        index_everything(client, service_tokens)
        alice = tokens.headers(role="CANDIDATE", user_id=uuid.UUID(ALICE))
        # Alice asks for "designer" resumes: she still only gets her own text
        mine = client.post("/semantic/retrieve", json={"collection": "resumes", "query": "graphic designer photoshop"},
                           headers=alice).json()["items"]
        assert {i["resume_id"] for i in mine} == {ALICE_RESUME}
        recruiter = tokens.headers(role="RECRUITER", user_id=RECRUITER)
        assert client.post("/semantic/retrieve", json={"collection": "resumes", "query": "python"},
                           headers=recruiter).status_code == 403

        # Published jobs are public; a closed one disappears from retrieval
        jobs = client.post("/semantic/retrieve", json={"collection": "jobs", "query": "python"}, headers=alice).json()
        assert [j["job_id"] for j in jobs["items"]] == [JOB]
        client.post(f"/internal/job-vectors/{JOB}/close", headers=service_tokens.headers(idempotency_key="c1"))
        assert client.post("/semantic/retrieve", json={"collection": "jobs", "query": "python"},
                           headers=alice).json()["items"] == []


def test_similarity_for_scoring(make_client, service_tokens):
    with make_client(fake_services) as client:
        index_everything(client, service_tokens)
        alice = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": ALICE}).json()["similarity"]
        bob = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": BOB}).json()["similarity"]
        assert 0 <= bob < alice <= 1
        missing = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": str(uuid.uuid4())})
        assert missing.status_code == 404 and missing.json()["error"]["code"] == "RESUME_NOT_INDEXED"

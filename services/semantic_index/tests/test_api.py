"""The HTTP API: who may call what, and that every search stays inside the caller's own data."""

import uuid

import httpx
from uuid6 import uuid7

from app.workflows.activities import SemanticActivities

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


STEPS = SemanticActivities()  # the workflow steps, called here the way a Temporal worker would


def index_everything(client):
    body = {"recruiter_id": str(RECRUITER), "title": "Backend Engineer", "description": "Python FastAPI APIs",
            "required_skills": ["python", "fastapi"]}
    assert client.portal.call(STEPS.index_job_vector, JOB, 2, body)["version"] == 2
    for resume_id in RESUMES:
        assert client.portal.call(STEPS.index_resume, resume_id)["chunks"] == 1


def test_recruiter_ranks_their_applicants_by_meaning(make_client, tokens):
    owner = tokens.mint(role="RECRUITER", user_id=RECRUITER)
    fake_services.owner_token = owner
    with make_client(fake_services) as client:
        index_everything(client)
        found = client.post("/semantic/search", json={"job_id": JOB}, headers={"Authorization": f"Bearer {owner}"}).json()
        assert [i["candidate_name"] for i in found["items"]] == ["Alice", "Bob"]  # the Python dev first
        by_query = client.post("/semantic/search", json={"job_id": JOB, "query": "designer photoshop"},
                               headers={"Authorization": f"Bearer {owner}"}).json()
        assert by_query["items"][0]["candidate_name"] == "Bob"

        # Another recruiter: Application says 404, and so do we
        other = tokens.headers(role="RECRUITER", user_id=OTHER_RECRUITER)
        assert client.post("/semantic/search", json={"job_id": JOB}, headers=other).status_code == 404
        assert client.post("/semantic/search", json={"job_id": JOB}, headers=tokens.headers(role="CANDIDATE")).status_code == 403


def test_retrieve_never_crosses_into_other_peoples_data(make_client, tokens):
    fake_services.owner_token = "unused"
    with make_client(fake_services) as client:
        index_everything(client)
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
        client.portal.call(STEPS.close_job_vectors, JOB)
        assert client.post("/semantic/retrieve", json={"collection": "jobs", "query": "python"},
                           headers=alice).json()["items"] == []


def test_similarity_for_scoring(make_client):
    with make_client(fake_services) as client:
        index_everything(client)
        alice = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": ALICE}).json()["similarity"]
        bob = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": BOB}).json()["similarity"]
        assert 0 <= bob < alice <= 1
        missing = client.get("/internal/similarity", params={"job_id": JOB, "candidate_id": str(uuid.uuid4())})
        assert missing.status_code == 404 and missing.json()["error"]["code"] == "RESUME_NOT_INDEXED"

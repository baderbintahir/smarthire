"""Real MongoDB and Redis in throwaway containers; a FAKE model, FAKE peer services (httpx.MockTransport)
and a fake orchestrator."""

import json
import uuid

import httpx
import pytest
from smarthire_common import testing

MONGO_IMAGE = "mongo:8.0.34"
JOB, OTHER_JOB = str(uuid.uuid4()), str(uuid.uuid4())
RECRUITER, OTHER_RECRUITER = uuid.uuid4(), uuid.uuid4()
ALICE, BOB = uuid.uuid4(), uuid.uuid4()  # candidates; both applied to JOB
APP_ALICE, APP_BOB = str(uuid.uuid4()), str(uuid.uuid4())
SCORES = {APP_ALICE: {"score": 88.0, "breakdown": {"rule_score": 90.0, "semantic_score": 80.0, "semantic_weight": 0.2,
                                                   "matched_skills": ["python"], "missing_skills": ["rust"],
                                                   "experience_match": {"required_years": 2, "candidate_years": 5, "points": 20}}},
          APP_BOB: {"score": 40.0, "breakdown": {"matched_skills": [], "missing_skills": ["python", "rust"]}}}


class FakeServices:
    """The other services, answering like the real ones would for the token they get."""

    def __init__(self, tokens) -> None:
        self.tokens = tokens
        self.calls: list[str] = []

    def owner(self, request) -> str | None:
        import jwt
        auth = request.headers.get("Authorization", "")
        return jwt.decode(auth.removeprefix("Bearer "), options={"verify_signature": False})["sub"] if auth else None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        host, path, me = request.url.host, request.url.path, self.owner(request)
        self.calls.append(f"{host}{path}")
        applications = {APP_ALICE: ALICE, APP_BOB: BOB}
        if host == "job" and path in (f"/jobs/{JOB}", f"/jobs/{OTHER_JOB}"):
            return httpx.Response(200, json={"id": path.split("/")[2], "title": "Backend Engineer", "status": "READY",
                                             "required_skills": ["python", "rust"], "description": "Build APIs"})
        if host == "enrichment":
            return httpx.Response(200, json={"skills": ["python", "rust"], "sections": {}})
        if host == "application" and path == f"/jobs/{JOB}/applications":
            if me != str(RECRUITER):
                return httpx.Response(404, json={"error": {"code": "JOB_NOT_FOUND", "message": "no"}})
            return httpx.Response(200, json={"items": [
                {"id": APP_ALICE, "candidate_id": str(ALICE), "candidate_name": "Alice", "current_stage": "SCREENING", "score": 88.0},
                {"id": APP_BOB, "candidate_id": str(BOB), "candidate_name": "Bob", "current_stage": "SCREENING", "score": 40.0}]})
        if host == "application" and path.startswith("/applications/"):
            app_id = path.split("/")[2]
            if app_id in applications and me in (str(RECRUITER), str(applications[app_id])):
                return httpx.Response(200, json={"id": app_id, "job_id": JOB, "candidate_id": str(applications[app_id])})
            return httpx.Response(404, json={"error": {"code": "APPLICATION_NOT_FOUND", "message": "no"}})
        if host == "scoring" and path.startswith("/scores/"):
            score = SCORES.get(path.split("/")[2])
            return httpx.Response(200, json=score) if score else httpx.Response(404, json={})
        if host == "candidate" and path == "/candidates/me":
            return httpx.Response(200, json={"id": me, "headline": "Python developer", "skills": ["python"],
                                             "experience_years": 5})
        if host == "candidate" and path.startswith("/candidates/"):
            return httpx.Response(200, json={"id": path.split("/")[2], "headline": "Dev", "skills": ["python"]})
        if host == "semantic" and path == "/semantic/retrieve":
            body = json.loads(request.content)
            if body["collection"] == "resumes":  # the real index filters by the token's candidate
                return httpx.Response(200, json={"items": [{"resume_id": "r", "chunk_no": 0, "text": f"resume of {me}"}]})
            return httpx.Response(200, json={"items": [{"job_id": JOB, "title": "Backend Engineer", "text": "Build APIs"}]})
        if host == "semantic" and path == "/semantic/search":
            return httpx.Response(200, json={"items": [
                {"candidate_id": str(ALICE), "similarity": 0.8, "matching_text": "Alice: Python APIs"}]})
        if host == "semantic" and path == "/internal/similarity":
            return httpx.Response(200, json={"similarity": 0.7})
        return httpx.Response(404, json={"error": {"code": "NOT_FOUND", "message": "no"}})


class FakeOrchestrator:
    """rank-applicants runs its commit step against the app for real; usage facts are only recorded."""

    def __init__(self, service_tokens) -> None:
        self.tokens, self.app, self.actions, self.down = service_tokens, None, [], False

    async def run_action(self, action: str, *, key: dict, input: dict) -> dict:
        from smarthire_common.errors import WorkflowsUnavailableError
        if self.down:
            raise WorkflowsUnavailableError()
        self.actions.append((action, key, input))
        if action == "rank-applicants":
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app), base_url="http://ai") as c:
                return (await c.post("/internal/assistant-jobs", json=input["job"], headers=self.tokens.headers())).json()
        return {"recorded": True}

    async def aclose(self) -> None:
        pass


@pytest.fixture(scope="session")
def mongo_url():
    from testcontainers.community.mongodb import MongoDbContainer

    with MongoDbContainer(MONGO_IMAGE) as mongo:
        yield mongo.get_connection_url()


@pytest.fixture(scope="session")
def redis_url():
    with testing.redis_container() as url:
        yield url


@pytest.fixture(scope="session")
def tokens():
    return testing.TokenFactory()


@pytest.fixture(scope="session")
def service_tokens():
    return testing.ServiceTokenFactory()


@pytest.fixture
def make_client(mongo_url, redis_url, tokens, service_tokens):
    from fastapi.testclient import TestClient
    from pymongo import MongoClient

    from app.config import Settings
    from app.main import create_app
    from app.services.llm import FakeLLM

    def build(llm=None):
        MongoClient(mongo_url).drop_database("assistant_test")
        testing.run(testing.flush_redis(redis_url))
        settings = Settings(mongo_url=mongo_url, mongo_database="assistant_test", redis_url=redis_url,
                            llm_provider="fake", job_url="http://job", enrichment_url="http://enrichment",
                            candidate_url="http://candidate", application_url="http://application",
                            scoring_url="http://scoring", semantic_url="http://semantic",
                            ranking_batch_size=1, _env_file=None)
        llm = llm or FakeLLM()
        services, orchestrator = FakeServices(tokens), FakeOrchestrator(service_tokens)
        app = create_app(settings, key_provider=tokens.key_provider, service_key_provider=service_tokens.key_provider,
                         llm=llm, orchestrator=orchestrator, transport=httpx.MockTransport(services))
        orchestrator.app = app
        client = TestClient(app)
        client.llm, client.services, client.orchestrator = llm, services, orchestrator
        return client
    return build

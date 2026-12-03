"""Design v3.0: the create_candidate_profile step (RegistrationWorkflow, RoleChangeWorkflow) is our own
activity on candidate-tq, called by name from the orchestrator's workflows."""

import uuid

from tests.conftest import run_step


def test_creates_an_empty_profile_once(client, activities, tokens):
    user_id = uuid.uuid4()
    assert run_step(client, activities.create_candidate_profile, str(user_id)) == {"candidate_id": str(user_id)}
    run_step(client, activities.create_candidate_profile, str(user_id))  # a retried step: still one profile
    profile = client.get("/candidates/me", headers=tokens.headers(role="CANDIDATE", user_id=user_id)).json()
    assert profile["headline"] is None and profile["skills"] == []


def test_a_profile_saved_first_is_kept(client, activities, tokens):
    """The candidate may save their profile before the workflow's step runs: the step must not wipe it."""
    user_id = uuid.uuid4()
    me = tokens.headers(role="CANDIDATE", user_id=user_id)
    saved = client.put("/candidates/me", json={"headline": "Jane's headline", "skills": ["python"],
                                               "experience_years": None, "education": []}, headers=me)
    assert saved.status_code == 200
    run_step(client, activities.create_candidate_profile, str(user_id))
    assert client.get("/candidates/me", headers=me).json()["headline"] == "Jane's headline"


def test_the_parser_container_runs_only_the_parse_step(settings):
    from app.workflows.activities import CandidateActivities

    parser = CandidateActivities(settings.model_copy(update={"activity_task_queue": "resume-tq"}))
    assert [a.__name__ for a in parser.all()] == ["parse_resume"]
    assert "parse_resume" not in [a.__name__ for a in CandidateActivities(settings).all()]

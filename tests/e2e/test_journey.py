"""Step 17.2: the whole product, end to end, through the gateway only (the stack must be running):

recruiter registers -> creates and publishes a job -> candidate registers -> uploads a resume -> applies ->
the application reaches SCREENING with a score -> emails in Mailpit -> metrics updated -> the assistant
answers a fit question -> the recruiter's background ranking job finishes.

The assistant needs ANTHROPIC_API_KEY. Without it the test still runs and checks the DEGRADED behaviour
instead: a fast 503 LLM_UNAVAILABLE, a score explanation answered without the model, hiring unaffected."""

import json
import sys
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).parent.parent / "workflows"))  # reuse the workflow suite's helpers
from test_workflows import (GATEWAY, apply, candidate_with_parsed_resume, completed, emails_to, wid,  # noqa: E402
                            published_job, register, wait_for)


def sse(response: httpx.Response) -> list[tuple[str, dict]]:
    out = []
    for block in response.text.strip().split("\n\n"):
        fields = dict(line.split(": ", 1) for line in block.split("\n") if ": " in line)
        out.append((fields["event"], json.loads(fields["data"])))
    return out


def test_the_whole_journey():
    recruiter_id, recruiter_token = register("RECRUITER")
    rec = {"Authorization": f"Bearer {recruiter_token}"}
    job = published_job(recruiter_token, title="Platform Engineer", required_skills=["Python", "Kubernetes"],
                        description="Run Python services on Kubernetes.\nRequirements:\n- 2 years of Docker")
    candidate_id, cand = candidate_with_parsed_resume()
    r = apply(cand, job["id"])
    assert r.status_code == 202
    application = r.json()
    completed(wid("application", job["id"], candidate_id))

    board = httpx.get(f"{GATEWAY}/jobs/{job['id']}/applications", headers=rec).json()["items"]
    assert board[0]["status"] == "SCREENING" and board[0]["score"] is not None
    wait_for(lambda: any("received" in s.lower() for s in emails_to(candidate_id)), timeout=30, what="candidate email")
    metrics = httpx.get(f"{GATEWAY}/analytics/metrics", headers=rec).json()
    assert metrics["total_applications"] >= 1

    # The candidate asks the assistant whether they fit the job
    r = httpx.post(f"{GATEWAY}/assistant/candidate", json={"message": "Am I a good fit for this job?", "job_id": job["id"]},
                   headers=cand, timeout=120)
    if r.status_code == 200:  # a model is configured: a streamed answer
        events = sse(r)
        assert events[0][0] == "start" and events[0][1]["intent"] == "fit_check"
        assert events[-1][0] in ("done", "error")
    else:  # no model: fail fast with a clear code, never hang
        assert r.status_code == 503 and r.json()["error"]["code"] == "LLM_UNAVAILABLE"

    # The recruiter asks why the application scored what it did: answered with or without the model
    r = httpx.post(f"{GATEWAY}/assistant/recruiter", json={"message": "Why was this candidate ranked like this?",
                                                           "application_id": application["id"]}, headers=rec, timeout=120)
    events = sse(r)
    assert events[-1][0] == "done"
    answer = "".join(d["text"] for e, d in events if e == "token")
    assert answer.strip()

    # The background ranking job (orchestrator workflow, batch by batch)
    r = httpx.post(f"{GATEWAY}/assistant/jobs", json={"kind": "rank_applicants", "job_id": job["id"]}, headers=rec, timeout=15)
    assert r.status_code == 202
    job_id = r.json()["id"]
    done = wait_for(lambda: (j := httpx.get(f"{GATEWAY}/assistant/jobs/{job_id}", headers=rec).json())["status"] != "RUNNING" and j,
                    timeout=60, what="the ranking job")
    assert done["status"] == "SUCCEEDED" and done["result"]["ranking"][0]["candidate_id"] == candidate_id

    # Hiring is never blocked by the assistant: the recruiter can still decide
    detail = httpx.get(f"{GATEWAY}/applications/{application['id']}", headers=rec).json()
    r = httpx.post(f"{GATEWAY}/applications/{application['id']}/decision", json={"decision": "HIRED", "version": detail["version"]},
                   headers=rec, timeout=15)
    assert r.status_code == 200

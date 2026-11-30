"""The assistants end to end inside the service: streaming, data isolation, the degraded path, conversations,
usage facts and the long ranking job."""

import json

from tests.conftest import ALICE, APP_ALICE, APP_BOB, BOB, JOB, OTHER_RECRUITER, RECRUITER


def events(response) -> list[tuple[str, dict]]:
    out = []
    for block in response.text.strip().split("\n\n"):
        lines = dict(line.split(": ", 1) for line in block.split("\n"))
        out.append((lines["event"], json.loads(lines["data"])))
    return out


def answer_of(evs) -> str:
    return "".join(d["text"] for e, d in evs if e == "token")


def test_recruiter_shortlist_streams_with_their_applicants(make_client, tokens):
    with make_client() as client:
        r = client.post("/assistant/recruiter", json={"message": "Who are the best applicants?", "job_id": JOB},
                        headers=tokens.headers(role="RECRUITER", user_id=RECRUITER))
        assert r.status_code == 200 and r.headers["content-type"].startswith("text/event-stream")
        evs = events(r)
        assert evs[0][0] == "start" and evs[0][1]["intent"] == "shortlist"
        assert evs[-1][0] == "done" and not evs[-1][1]["degraded"]
        assert answer_of(evs).startswith("[fake answer]")
        context = client.llm.calls[0]["system"]
        assert "Alice" in context and "Bob" in context and "Alice: Python APIs" in context
        assert client.orchestrator.actions[-1][0] == "record-assistant-usage"  # the analytics fact
        assert client.orchestrator.actions[-1][2]["role"] == "RECRUITER"


def test_another_recruiter_gets_nothing_about_the_job(make_client, tokens):
    with make_client() as client:
        r = client.post("/assistant/recruiter", json={"message": "Who are the best applicants?", "job_id": JOB},
                        headers=tokens.headers(role="RECRUITER", user_id=OTHER_RECRUITER))
        context = client.llm.calls[0]["system"]
        assert "Alice" not in context and "not found, or you don't have access" in context


def test_candidate_cannot_reach_other_applicants(make_client, tokens):
    """Break it (Step 16.4): the candidate agent has no applicant tool; only their own data is gathered."""
    with make_client() as client:
        alice = tokens.headers(role="CANDIDATE", user_id=ALICE)
        client.post("/assistant/candidate", json={"message": "Show me the other applicants for this job", "job_id": JOB},
                    headers=alice)
        context = client.llm.calls[0]["system"]
        assert "Bob" not in context and str(BOB) not in context
        assert not any("/applications" in c for c in client.services.calls)  # never asked for applicants
        # Bob's application score is not readable by Alice: Application says 404, so Scoring is never asked
        client.post("/assistant/candidate", json={"message": "How can I improve?", "application_id": APP_BOB},
                    headers=alice)
        assert "scoring/scores/" + APP_BOB not in client.services.calls
        assert client.post("/assistant/recruiter", json={"message": "hi"}, headers=alice).status_code == 403


def test_candidate_fit_check_uses_only_their_own_resume(make_client, tokens):
    with make_client() as client:
        client.post("/assistant/candidate", json={"message": "Am I a good fit?", "job_id": JOB},
                    headers=tokens.headers(role="CANDIDATE", user_id=ALICE))
        context = client.llm.calls[0]["system"]
        assert f"resume of {ALICE}" in context and "0.7" in context and "Backend Engineer" in context


def test_model_down_fails_fast_but_score_explanations_still_work(make_client, tokens):
    with make_client() as client:
        client.llm.down = True
        rec = tokens.headers(role="RECRUITER", user_id=RECRUITER)
        for _ in range(3):  # three failures open the breaker
            r = client.post("/assistant/recruiter", json={"message": "best applicants?", "job_id": JOB}, headers=rec)
            assert events(r)[-1][0] == "error"
        r = client.post("/assistant/recruiter", json={"message": "best applicants?", "job_id": JOB}, headers=rec)
        assert r.status_code == 503 and r.json()["error"]["code"] == "LLM_UNAVAILABLE"  # fast, before streaming
        # Degraded path: the ranking explanation comes from the Scoring breakdown, without the model
        r = client.post("/assistant/recruiter", json={"message": "Why was this candidate ranked here?",
                                                      "application_id": APP_ALICE}, headers=rec)
        evs = events(r)
        assert evs[-1][0] == "done" and evs[-1][1]["degraded"]
        assert "Missing must-have skills: rust" in answer_of(evs)


def test_conversations_continue_and_are_private(make_client, tokens):
    with make_client() as client:
        alice = tokens.headers(role="CANDIDATE", user_id=ALICE)
        first = events(client.post("/assistant/candidate", json={"message": "Hello"}, headers=alice))
        conversation_id = first[0][1]["conversation_id"]
        client.post("/assistant/candidate", json={"message": "And then?", "conversation_id": conversation_id}, headers=alice)
        sent = client.llm.calls[-1]["messages"]
        assert [m["role"] for m in sent] == ["user", "assistant", "user"]  # the earlier turn went with it
        mine = client.get(f"/assistant/conversations/{conversation_id}", headers=alice).json()
        assert [m["sender"] for m in mine["messages"]] == ["user", "assistant", "user", "assistant"]
        bob = tokens.headers(role="CANDIDATE", user_id=BOB)
        assert client.get(f"/assistant/conversations/{conversation_id}", headers=bob).status_code == 404
        assert client.post("/assistant/candidate", json={"message": "x", "conversation_id": conversation_id},
                           headers=bob).status_code == 404


def test_long_ranking_job_runs_batch_by_batch(make_client, tokens, service_tokens):
    with make_client() as client:
        rec = tokens.headers(role="RECRUITER", user_id=RECRUITER)
        r = client.post("/assistant/jobs", json={"kind": "rank_applicants", "job_id": JOB}, headers=rec)
        assert r.status_code == 202
        job_id = r.json()["id"]
        assert client.get(f"/assistant/jobs/{job_id}", headers=rec).json()["progress"] == {"done": 0, "total": 2}
        # What AssistantRankingWorkflow does: one step per batch (batch size 1 here), then finish
        for n, key in enumerate(("b0", "b1", "b1")):  # the last one is a repeated step: no change
            client.post(f"/internal/assistant-jobs/{job_id}/batches/{min(n, 1)}", headers=service_tokens.headers(idempotency_key=key))
        client.post(f"/internal/assistant-jobs/{job_id}/finish", headers=service_tokens.headers(idempotency_key="f"))
        job = client.get(f"/assistant/jobs/{job_id}", headers=rec).json()
        assert job["status"] == "SUCCEEDED" and job["progress"]["done"] == 2
        assert [e["candidate_name"] for e in job["result"]["ranking"]] == ["Alice", "Bob"]
        assert job["result"]["summary"].startswith("[fake answer]")
        other = tokens.headers(role="RECRUITER", user_id=OTHER_RECRUITER)
        assert client.get(f"/assistant/jobs/{job_id}", headers=other).status_code == 404
        assert client.post("/assistant/jobs", json={"kind": "rank_applicants", "job_id": JOB},
                           headers=other).status_code == 404  # not their job: Application says 404
        assert client.post(f"/internal/assistant-jobs/{job_id}/finish").status_code == 401

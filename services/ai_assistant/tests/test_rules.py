"""Pure rules: intent classification and the answers that need no model."""

import pytest

from app.domain.intents import classify
from app.domain.ranking import explain_score, rank


@pytest.mark.parametrize(("agent", "message", "ids", "intent"), [
    ("recruiter", "Who are the best applicants?", {"job_id": "j"}, "shortlist"),
    ("recruiter", "Why was this candidate ranked so low?", {"application_id": "a"}, "explain_ranking"),
    ("recruiter", "Summarize this resume", {"application_id": "a"}, "summarize_resume"),
    ("recruiter", "How can I improve the job description?", {"job_id": "j"}, "optimize_jd"),
    ("recruiter", "Summarize this resume", {}, "general"),  # nothing to summarize without an application
    ("candidate", "Am I a good fit for this job?", {"job_id": "j"}, "fit_check"),
    ("candidate", "How can I improve my application?", {}, "improve_application"),
    ("candidate", "What do the requirements mean?", {"job_id": "j"}, "explain_requirements"),
    ("candidate", "Hello there", {}, "general"),
])
def test_classify(agent, message, ids, intent):
    assert classify(agent, message, **ids) == intent


def test_score_explained_without_a_model():
    text = explain_score({"score": 88.0, "breakdown": {"rule_score": 90, "semantic_score": 80, "semantic_weight": 0.2,
                                                       "matched_skills": ["python"], "missing_skills": ["rust"]}})
    assert "88.0" in text and "Missing must-have skills: rust" in text and "weighted 20%" in text


def test_rank_puts_scored_first_then_by_similarity():
    ranked = rank([{"id": "a", "score": None, "similarity": 0.9}, {"id": "b", "score": 70, "similarity": 0.1},
                   {"id": "c", "score": 90, "similarity": 0.1}])
    assert [(r["id"], r["rank"]) for r in ranked] == [("c", 1), ("b", 2), ("a", 3)]


async def test_missing_api_key_is_an_outage_not_a_crash(monkeypatch):
    """No ANTHROPIC_API_KEY configured: the SDK fails at call time; the assistant must see LLMUnavailable
    (fast 503, breaker), never an unhandled error in the middle of a stream."""
    from app.services.llm import AnthropicLLM, LLMUnavailable, Usage

    for name in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", "/nonexistent")  # no `ant auth login` profile either
    llm = AnthropicLLM("claude-opus-5-5", effort="low", max_tokens=100, timeout=5)
    with pytest.raises(LLMUnavailable, match="no API key"):
        async for _ in llm.stream("system", [{"role": "user", "content": "hi"}], Usage()):
            pass

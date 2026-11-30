"""Which kind of question is this? (pure, no I/O). Rules, not a model call: the answer is instant, free,
testable, and still works when the LLM is down (the ranking explanation has a non-LLM fallback).
Explicit ids in the request (job_id, application_id) say WHAT the question is about."""

import re

RECRUITER_INTENTS = ("shortlist", "summarize_resume", "optimize_jd", "explain_ranking", "general")
CANDIDATE_INTENTS = ("fit_check", "improve_application", "explain_requirements", "general")

_RULES = {
    "recruiter": [
        ("explain_ranking", r"\b(why|explain|reason)\b.*\b(rank|score|scored|ranked|position)\b|\bbreakdown\b"),
        ("summarize_resume", r"\b(summar\w*|resume|cv|profile|background)\b"),
        ("optimize_jd", r"\b(improve|optimi[sz]e|rewrite|better)\b.*\b(job|description|jd|posting|ad)\b|\bjd\b"),
        ("shortlist", r"\b(shortlist|best|top|strongest|rank|who should|candidates?|applicants?)\b"),
    ],
    "candidate": [
        ("fit_check", r"\b(fit|match|suitable|qualified|chance|good for)\b"),
        ("improve_application", r"\b(improve|better|stronger|tips?|missing|add to my)\b"),
        ("explain_requirements", r"\b(require\w*|mean|explain|what is|skills? needed)\b"),
    ],
}


def classify(agent: str, message: str, *, job_id=None, application_id=None) -> str:
    text = message.lower()
    for intent, pattern in _RULES[agent]:
        if re.search(pattern, text):
            return _needs_context(agent, intent, job_id, application_id)
    return "general"


def _needs_context(agent: str, intent: str, job_id, application_id) -> str:
    """An intent the request can't support (no job / application given) becomes a general question."""
    if agent == "recruiter":
        if intent in ("explain_ranking", "summarize_resume") and application_id is None:
            return "general"
        if intent in ("shortlist", "optimize_jd") and job_id is None:
            return "general"
    elif intent in ("fit_check", "explain_requirements") and job_id is None:
        return "general"
    return intent

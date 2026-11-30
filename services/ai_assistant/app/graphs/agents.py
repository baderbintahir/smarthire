"""The two agents (Steps 16.3, 16.4) as LangGraph graphs. Same shape for both:

    classify  ->  gather  ->  generate
    (intent)      (tools: context the user may see)      (the model, streamed token by token)

A graph is a small state machine: each node reads the state and returns the keys it changes; edges say
what runs next. The tokens leave the graph through LangGraph's stream writer, so the API can forward them
over SSE while the model is still writing.

What each agent may gather is decided HERE, per intent, and only through the tools (user's token). The
candidate agent has no tool that lists applicants: "show me the other applicants" has nothing to read."""

from typing import TypedDict

from langgraph.config import get_stream_writer
from langgraph.graph import END, START, StateGraph
from langchain_core.runnables import RunnableConfig
from smarthire_common.errors import AppError
from smarthire_common.telemetry import get_tracer

from app.domain.intents import classify
from app.domain.prompts import system_prompt
from app.domain.ranking import explain_score
from app.services.llm import LLMUnavailable

tracer = get_tracer()


class State(TypedDict, total=False):
    agent: str  # "recruiter" or "candidate"
    user_id: str
    message: str
    history: list[dict]  # earlier turns: [{"role": "user"|"assistant", "content": ...}]
    job_id: str | None
    application_id: str | None
    intent: str
    context: dict
    fallback: str | None  # an answer that needs no model (degraded path), when one exists
    answer: str
    degraded: bool


def _deps(config: RunnableConfig):
    c = config["configurable"]
    return c["tools"], c["llm"], c["usage"]


async def classify_node(state: State) -> dict:
    with tracer.start_as_current_span("assistant.classify"):
        return {"intent": classify(state["agent"], state["message"], job_id=state.get("job_id"),
                                   application_id=state.get("application_id"))}


async def gather_node(state: State, config: RunnableConfig) -> dict:
    tools, _, _ = _deps(config)
    with tracer.start_as_current_span("assistant.gather") as span:
        span.set_attribute("assistant.intent", state["intent"])
        gather = RECRUITER if state["agent"] == "recruiter" else CANDIDATE
        context, fallback = await gather[state["intent"]](tools, state)
        return {"context": context, "fallback": fallback}


async def generate_node(state: State, config: RunnableConfig) -> dict:
    _, llm, usage = _deps(config)
    write = get_stream_writer()
    messages = [*state.get("history", []), {"role": "user", "content": state["message"]}]
    parts: list[str] = []
    try:
        async for text in llm.stream(system_prompt(state["agent"], state["intent"], state["context"]), messages, usage):
            parts.append(text)
            write({"type": "token", "text": text})
    except LLMUnavailable:
        if state.get("fallback") is None or parts:
            raise  # nothing to fall back to (or half an answer already sent): the API reports the outage
        write({"type": "token", "text": state["fallback"]})  # degraded: the same facts, without the model
        return {"answer": state["fallback"], "degraded": True}
    return {"answer": "".join(parts), "degraded": False}


def build(agent: str):
    graph = StateGraph(State)
    graph.add_node("classify", classify_node)
    graph.add_node("gather", gather_node)
    graph.add_node("generate", generate_node)
    graph.add_edge(START, "classify")
    graph.add_edge("classify", "gather")
    graph.add_edge("gather", "generate")
    graph.add_edge("generate", END)
    return graph.compile()


# ---------------------------------------------------------------- what each intent may read


def _missing(what: str) -> dict:
    return {"note": f"{what} was not found, or you don't have access to it."}


async def _shortlist(tools, s):
    applicants = await tools.get_applicants(s["job_id"])
    if applicants is None:
        return _missing("The job"), None
    try:
        by_meaning = {i["candidate_id"]: i for i in await tools.search_applicants(s["job_id"], limit=20) or []}
    except AppError:  # the job isn't indexed yet: rank by score alone
        by_meaning = {}
    ranked = sorted(applicants, key=lambda a: (a.get("score") or 0), reverse=True)[:20]
    return {"job": await tools.get_job(s["job_id"]), "applicants": [
        {"candidate_name": a["candidate_name"], "application_id": a["id"], "stage": a["current_stage"],
         "score": a.get("score"), "similarity": by_meaning.get(a["candidate_id"], {}).get("similarity"),
         "best_matching_resume_text": by_meaning.get(a["candidate_id"], {}).get("matching_text")}
        for a in ranked]}, None


async def _summarize(tools, s):
    application = await tools.get_application(s["application_id"])
    if application is None:
        return _missing("The application"), None
    candidate_id = str(application["candidate_id"])
    matches = await tools.search_applicants(str(application["job_id"]), limit=50) or []
    return {"application": application, "candidate": await tools.get_candidate_profile(candidate_id),
            "score": await tools.get_score(s["application_id"]),
            "resume_text": next((m["matching_text"] for m in matches if m["candidate_id"] == candidate_id), None)}, None


async def _optimize_jd(tools, s):
    job = await tools.get_job(s["job_id"])
    if job is None:
        return _missing("The job"), None
    return {"job": job, "structured": await tools.get_structured_job(s["job_id"])}, None


async def _explain_ranking(tools, s):
    application = await tools.get_application(s["application_id"])
    score = await tools.get_score(s["application_id"]) if application else None
    if score is None:
        return _missing("A score for this application"), None
    return {"application": application, "score": score}, explain_score(score)


async def _recruiter_general(tools, s):
    context = {"published_jobs_matching_the_question": await tools.semantic_retrieve("jobs", s["message"])}
    if s.get("job_id"):
        context["job"] = await tools.get_job(s["job_id"])
    return context, None


async def _job_and_me(tools, s):
    me = await tools.my_profile()
    job = await tools.get_job(s["job_id"]) if s.get("job_id") else None
    context = {"my_profile": me}
    if job is not None:
        context |= {"job": job, "structured": await tools.get_structured_job(s["job_id"])}
    return context, me, job


async def _fit_check(tools, s):
    context, me, job = await _job_and_me(tools, s)
    if job is None:
        return _missing("The job"), None
    query = f"{job['title']} {' '.join(job.get('required_skills', []))}"
    context |= {"my_resume_parts_relevant_to_the_job": await tools.semantic_retrieve("resumes", query),
                "meaning_similarity_0_to_1": await tools.similarity(s["job_id"], s["user_id"]) if me else None}
    return context, None


async def _improve(tools, s):
    context, _, _ = await _job_and_me(tools, s)
    context["my_resume_parts"] = await tools.semantic_retrieve("resumes", s["message"])
    if s.get("application_id"):
        context["my_score"] = await tools.get_score(s["application_id"])  # 404 unless it is MY application
    return context, None


async def _explain_requirements(tools, s):
    job = await tools.get_job(s["job_id"])
    if job is None:
        return _missing("The job"), None
    return {"job": job, "structured": await tools.get_structured_job(s["job_id"])}, None


async def _candidate_general(tools, s):
    return {"my_profile": await tools.my_profile(),
            "published_jobs_matching_the_question": await tools.semantic_retrieve("jobs", s["message"])}, None


RECRUITER = {"shortlist": _shortlist, "summarize_resume": _summarize, "optimize_jd": _optimize_jd,
             "explain_ranking": _explain_ranking, "general": _recruiter_general}
CANDIDATE = {"fit_check": _fit_check, "improve_application": _improve,
             "explain_requirements": _explain_requirements, "general": _candidate_general}

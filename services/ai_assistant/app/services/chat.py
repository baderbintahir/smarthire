"""One question, one streamed answer (Step 16.5).

The answer goes out as SERVER-SENT EVENTS: one HTTP response that stays open, the server writing
`event: <name>` / `data: <json>` blocks as they happen. The browser shows each token as it arrives.

    start   {conversation_id, intent}
    token   {text}                        many
    done    {message_id, degraded, tokens_in, tokens_out}
    error   {code, message}               instead of done, if the model fails mid-answer

Before the stream opens, everything that can be refused is refused with a normal JSON error: an unknown
conversation (404), the model unavailable with no fallback for this intent (503 LLM_UNAVAILABLE)."""

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator

from smarthire_common.auth import CurrentUser
from smarthire_common.errors import AppError, NotFoundError

from app import metrics
from app.domain.intents import classify
from app.repositories import conversations
from app.services.llm import LLMUnavailable, Usage

log = logging.getLogger(__name__)
_background: set[asyncio.Task] = set()  # keeps fire-and-forget tasks alive until they finish

AGENT_ROLE = {"recruiter": "RECRUITER", "candidate": "CANDIDATE"}
WITH_FALLBACK = {"explain_ranking"}  # intents that can still be answered without the model


def _event(name: str, data: dict) -> bytes:
    return f"event: {name}\ndata: {json.dumps(data, default=str)}\n\n".encode()


async def prepare(state, user: CurrentUser, agent: str, body) -> tuple[str, list[dict], str]:
    """Refusals before streaming. Returns (conversation_id, history, intent)."""
    intent = classify(agent, body.message, job_id=body.job_id, application_id=body.application_id)
    if not state.llm.available and intent not in WITH_FALLBACK:
        metrics.QUERIES.labels(agent=agent, intent=intent, outcome="unavailable").inc()
        raise AppError("The assistant is temporarily unavailable. Hiring features are not affected; try again soon.",
                       code="LLM_UNAVAILABLE", http_status=503, headers={"Retry-After": "30"})
    if body.conversation_id:
        if await conversations.get_own(body.conversation_id, str(user.user_id), agent) is None:
            raise NotFoundError("Conversation not found", code="CONVERSATION_NOT_FOUND")
        conversation_id = body.conversation_id
        history = await conversations.history(conversation_id, state.settings.history_messages)
    else:
        conversation_id = await conversations.start(str(user.user_id), AGENT_ROLE[agent], agent, body.message)
        history = []
    return conversation_id, history, intent


async def stream_answer(state, user: CurrentUser, agent: str, body, tools, conversation_id: str,
                        history: list[dict], intent: str) -> AsyncIterator[bytes]:
    await conversations.add_message(conversation_id, "user", body.message)
    yield _event("start", {"conversation_id": conversation_id, "intent": intent})
    usage, started = Usage(), time.perf_counter()
    graph_input = {"agent": agent, "user_id": str(user.user_id), "message": body.message, "history": history,
                   "job_id": body.job_id, "application_id": body.application_id}
    config = {"configurable": {"tools": tools, "llm": state.llm, "usage": usage}}
    answer, degraded = [], False
    try:
        async for chunk in state.graphs[agent].astream(graph_input, config, stream_mode=["custom", "updates"]):
            mode, payload = chunk
            if mode == "custom":
                answer.append(payload["text"])
                yield _event("token", {"text": payload["text"]})
            elif "generate" in payload:
                degraded = payload["generate"].get("degraded", False)
    except LLMUnavailable:
        metrics.QUERIES.labels(agent=agent, intent=intent, outcome="unavailable").inc()
        yield _event("error", {"code": "LLM_UNAVAILABLE", "message": "The assistant stopped answering; try again soon."})
        return
    except AppError as exc:  # a service the tools asked refused or is down
        metrics.QUERIES.labels(agent=agent, intent=intent, outcome="error").inc()
        yield _event("error", {"code": exc.code, "message": exc.message})
        return
    message_id = await conversations.add_message(conversation_id, "assistant", "".join(answer),
                                                 tokens_in=usage.tokens_in, tokens_out=usage.tokens_out)
    metrics.QUERIES.labels(agent=agent, intent=intent, outcome="degraded" if degraded else "ok").inc()
    yield _event("done", {"message_id": message_id, "degraded": degraded, "refused": usage.refused,
                          "tokens_in": usage.tokens_in, "tokens_out": usage.tokens_out})
    _record_usage(state, message_id, AGENT_ROLE[agent], intent, usage, time.perf_counter() - started)


def _record_usage(state, message_id: str, role: str, intent: str, usage: Usage, seconds: float) -> None:
    """The AssistantQueryCompleted fact for Analytics (Step 16.7), through the orchestrator (only workflows
    record facts, design v2.0). Best effort, in the background: the user already has the answer."""
    async def record() -> None:
        try:
            await state.orchestrator.run_action(
                "record-assistant-usage", key={"message_id": message_id},
                input={"role": role, "intent": intent, "tokens_in": usage.tokens_in, "tokens_out": usage.tokens_out,
                       "latency_ms": int(seconds * 1000)})
        except Exception as exc:  # orchestrator down: one usage fact lost, the conversation is unaffected
            log.warning("could not record assistant usage for %s: %s", message_id, exc)

    task = asyncio.create_task(record())
    _background.add(task)
    task.add_done_callback(_background.discard)


async def my_conversations(user: CurrentUser) -> list[dict]:
    return await conversations.list_own(str(user.user_id))


async def my_conversation(user: CurrentUser, conversation_id: str) -> dict:
    owned = [c for c in await conversations.list_own(str(user.user_id), limit=1000) if c["id"] == conversation_id]
    if not owned:
        raise NotFoundError("Conversation not found", code="CONVERSATION_NOT_FOUND")
    return {**owned[0], "messages": await conversations.messages_of(conversation_id)}

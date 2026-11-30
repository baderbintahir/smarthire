"""The language model behind the assistants (Step 16.1). One interface, two implementations:

    AnthropicLLM   Claude through the official Anthropic SDK, streamed
    FakeLLM        deterministic, for tests (no network, no key)

Both are wrapped by Guarded: a timeout and a CIRCUIT BREAKER. After a few failures in a row the breaker
opens and calls fail at once (503 LLM_UNAVAILABLE) instead of making every user wait for a timeout; one
trial call is let through after the reset time. Hiring flows never call the LLM, so they are unaffected."""

import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Protocol

from smarthire_common.breaker import CircuitBreaker
from smarthire_common.telemetry import get_tracer

from app import metrics

tracer = get_tracer()


class LLMUnavailable(Exception):
    """The provider can't answer now (down, timeout, rate-limited, breaker open)."""


@dataclass
class Usage:
    tokens_in: int = 0
    tokens_out: int = 0
    refused: bool = False
    extra: dict = field(default_factory=dict)


class LLM(Protocol):
    model: str

    def stream(self, system: str, messages: list[dict], usage: Usage) -> AsyncIterator[str]: ...


class AnthropicLLM:
    # Server-side fallback (beta): if Claude's safety classifiers decline, the same request is re-run on the
    # model Anthropic recommends for that refusal category, inside the same call
    FALLBACK_BETA = "server-side-fallback-2026-07-01"

    def __init__(self, model: str, *, effort: str, max_tokens: int, timeout: float) -> None:
        import anthropic  # here: test runs with the fake provider never import it

        self._anthropic = anthropic
        # max_retries=1: the online path can't wait through many retries; the breaker handles outages
        self._client = anthropic.AsyncAnthropic(timeout=timeout, max_retries=1)  # key: ANTHROPIC_API_KEY
        self.model, self._effort, self._max_tokens = model, effort, max_tokens

    async def stream(self, system: str, messages: list[dict], usage: Usage) -> AsyncIterator[str]:
        a = self._anthropic
        try:
            async with self._client.beta.messages.stream(
                model=self.model, max_tokens=self._max_tokens, system=system, messages=messages,
                output_config={"effort": self._effort}, betas=[self.FALLBACK_BETA], fallbacks="default",
            ) as stream:
                async for text in stream.text_stream:
                    yield text
                final = await stream.get_final_message()
        except (a.APIConnectionError, a.APITimeoutError, a.RateLimitError, a.InternalServerError) as exc:
            raise LLMUnavailable(f"{type(exc).__name__}") from None
        except a.APIStatusError as exc:  # 401 (bad key), 400, ...: a configuration problem, not a user's
            raise LLMUnavailable(f"provider answered {exc.status_code}") from None
        except TypeError as exc:
            if "authentication" not in str(exc):
                raise  # a real bug: let it show
            raise LLMUnavailable("no API key configured (ANTHROPIC_API_KEY)") from None
        usage.tokens_in, usage.tokens_out = final.usage.input_tokens, final.usage.output_tokens
        usage.refused = final.stop_reason == "refusal"  # declined (also by the fallback model)


class FakeLLM:
    """Echoes what it was given, so tests can check WHICH context reached the model."""

    model = "fake"

    def __init__(self) -> None:
        self.down = False  # tests flip it to simulate an outage
        self.calls: list[dict] = []

    async def stream(self, system: str, messages: list[dict], usage: Usage) -> AsyncIterator[str]:
        if self.down:
            raise LLMUnavailable("fake outage")
        self.calls.append({"system": system, "messages": messages})
        for word in f"[fake answer] {messages[-1]['content'][-300:]}".split(" "):
            yield word + " "
        usage.tokens_in, usage.tokens_out = len(system) // 4, 20


class Guarded:
    def __init__(self, llm: LLM, breaker: CircuitBreaker) -> None:
        self.llm, self.breaker = llm, breaker

    @property
    def available(self) -> bool:
        return self.breaker.is_call_allowed()

    async def stream(self, system: str, messages: list[dict], usage: Usage) -> AsyncIterator[str]:
        if not self.breaker.is_call_allowed():
            raise LLMUnavailable("circuit open")
        started = time.perf_counter()
        with tracer.start_as_current_span("llm.stream") as span:  # one span per model call (Step 16.7)
            span.set_attribute("gen_ai.request.model", self.llm.model)
            try:
                async for text in self.llm.stream(system, messages, usage):
                    yield text
            except LLMUnavailable:
                self.breaker.failure()
                metrics.LLM_CALLS.labels(outcome="unavailable").inc()
                raise
            self.breaker.success()
            span.set_attribute("gen_ai.usage.input_tokens", usage.tokens_in)
            span.set_attribute("gen_ai.usage.output_tokens", usage.tokens_out)
        metrics.LLM_LATENCY.labels(model=self.llm.model).observe(time.perf_counter() - started)
        metrics.LLM_TOKENS.labels(direction="input").inc(usage.tokens_in)
        metrics.LLM_TOKENS.labels(direction="output").inc(usage.tokens_out)
        metrics.LLM_CALLS.labels(outcome="refused" if usage.refused else "ok").inc()


def make_llm(settings) -> LLM:
    if settings.llm_provider == "anthropic":
        return AnthropicLLM(settings.llm_model, effort=settings.llm_effort, max_tokens=settings.llm_max_tokens,
                            timeout=settings.llm_timeout_seconds)
    if settings.llm_provider == "fake":
        return FakeLLM()
    raise ValueError(f"unknown llm_provider {settings.llm_provider!r} (anthropic or fake)")

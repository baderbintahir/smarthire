"""Assistant metrics (Step 16.7), next to the chassis' HTTP metrics on GET /metrics."""

from prometheus_client import Counter, Histogram

LLM_LATENCY = Histogram("assistant_llm_latency_seconds", "Time for one streamed model answer", ["model"],
                        buckets=(0.5, 1, 2, 5, 10, 20, 40, 60))
LLM_TOKENS = Counter("assistant_llm_tokens_total", "Model tokens used", ["direction"])
LLM_CALLS = Counter("assistant_llm_calls_total", "Model calls by outcome (ok, refused, unavailable)", ["outcome"])
QUERIES = Counter("assistant_queries_total", "Questions answered", ["agent", "intent", "outcome"])

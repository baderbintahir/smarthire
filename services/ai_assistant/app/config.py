from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "ai_assistant"
    port: int = 8010
    activity_task_queue: str = "assistant-tq"  # design v3.0: where this service runs its activities
    mongo_url: str = "mongodb://localhost:27017/?directConnection=true"  # mongo:27017 in Compose
    mongo_database: str = "assistant"  # conversations, messages, assistant_jobs (E.11)
    redis_url: str = "redis://localhost:6379/0"  # token denylist (it verifies user tokens, rule 7)

    # The services the tools ask. Public APIs get the USER's token (their permission checks apply);
    # internal reads (structured job, score, similarity) are only called after a public check passed
    job_url: str = "http://job:8002"
    enrichment_url: str = "http://job_enrichment:8003"
    candidate_url: str = "http://candidate:8004"
    application_url: str = "http://application:8005"
    scoring_url: str = "http://scoring:8006"
    semantic_url: str = "http://semantic_index:8009"
    tool_timeout_seconds: float = 5.0

    # The model (Step 16.1). "anthropic": Claude via the official SDK, key from ANTHROPIC_API_KEY.
    # "fake": deterministic answers for tests
    llm_provider: str = "anthropic"
    llm_model: str = "claude-opus-5-5"
    llm_effort: str = "low"  # chat answers: low effort keeps them quick and cheap
    llm_max_tokens: int = 8000  # chat answers are short; this caps a runaway answer's cost
    llm_timeout_seconds: float = 60.0  # the online path: a user is waiting
    llm_breaker_failures: int = 3  # this many failures in a row -> fail fast (503) for llm_breaker_reset_seconds
    llm_breaker_reset_seconds: float = 30.0

    history_messages: int = 10  # earlier turns sent with a question
    ranking_batch_size: int = 25  # long jobs (Step 16.6): applications per workflow step

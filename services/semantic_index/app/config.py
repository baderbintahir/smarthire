from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "semantic_index"
    port: int = 8009
    activity_task_queue: str = "semantic-tq"  # design v3.0: where this service runs its activities
    qdrant_url: str = "http://localhost:6333"  # http://qdrant:6333 in Compose
    redis_url: str = "redis://localhost:6379/0"  # the token denylist (redis://redis:6379/0 in Compose)
    candidate_url: str = "http://candidate:8004"  # internal API: the text of a parsed resume
    application_url: str = "http://application:8005"  # public API (user's token): a job's applicants

    # Step 15.2: which model turns text into vectors. "local" = all-MiniLM-L6-v2 on this machine (no API key),
    # "api" = an OpenAI-compatible /embeddings endpoint, "hash" = a tiny deterministic stand-in for tests.
    # The vector size comes from the model: changing it means re-indexing into new collections
    embedding_provider: str = "local"
    embedding_model: str = "sentence-transformers/all-MiniLM-L6-v2"
    embedding_cache_dir: str = ".cache/models"  # /models in Compose (a volume: downloaded once)
    embedding_api_url: str = "https://api.openai.com/v1"
    embedding_api_key: str = ""
    embedding_api_model: str = "text-embedding-3-small"
    embedding_api_size: int = 1536

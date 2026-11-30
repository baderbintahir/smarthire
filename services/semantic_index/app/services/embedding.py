"""Step 15.2: the embedding provider. An EMBEDDING is a list of numbers (a vector) that stands for the meaning
of a text: texts about similar things get vectors pointing in similar directions, so "Python backend
developer" lands near "Django engineer" even with no word in common.

Every provider has the same two members, so the rest of the service never knows which one runs:
    size            how many numbers per vector (the Qdrant collections are created with it)
    embed(texts)    one vector per text

Vectors from different models can't be compared, so switching models means re-indexing everything."""

import asyncio
import hashlib
import math
import re
from typing import Protocol

import httpx

from app.config import Settings


class Embedder(Protocol):
    size: int

    async def embed(self, texts: list[str]) -> list[list[float]]: ...


class LocalEmbedder:
    """all-MiniLM-L6-v2 on this machine via fastembed (ONNX Runtime: no PyTorch, small image). The model
    (~90 MB) is downloaded on first start into cache_dir and loaded once; no API key, no cost."""

    size = 384

    def __init__(self, model: str, cache_dir: str) -> None:
        from fastembed import TextEmbedding  # imported here: tests with the hash provider don't need it

        self._model = TextEmbedding(model_name=model, cache_dir=cache_dir)

    async def embed(self, texts: list[str]) -> list[list[float]]:
        # CPU-bound: in a thread, so the service keeps answering health checks while it works
        return await asyncio.to_thread(lambda: [v.tolist() for v in self._model.embed(texts)])


class ApiEmbedder:
    """Any OpenAI-compatible POST /embeddings endpoint (OpenAI, a local Ollama, ...)."""

    def __init__(self, url: str, key: str, model: str, size: int) -> None:
        self.size = size
        self._model = model
        self._http = httpx.AsyncClient(base_url=url.rstrip("/"), timeout=20.0,
                                       headers={"Authorization": f"Bearer {key}"} if key else {})

    async def embed(self, texts: list[str]) -> list[list[float]]:
        response = await self._http.post("/embeddings", json={"model": self._model, "input": texts})
        response.raise_for_status()
        return [item["embedding"] for item in sorted(response.json()["data"], key=lambda item: item["index"])]


class HashEmbedder:
    """For tests only: each word adds 1 to a slot chosen by its hash, then the vector is scaled to length 1.
    No meaning, but deterministic, and texts sharing words ARE similar, which is enough to test ranking."""

    size = 384

    async def embed(self, texts: list[str]) -> list[list[float]]:
        return [self._one(text) for text in texts]

    def _one(self, text: str) -> list[float]:
        vector = [0.0] * self.size
        for word in re.findall(r"[a-z0-9+#]+", text.lower()):
            vector[int(hashlib.md5(word.encode()).hexdigest(), 16) % self.size] += 1.0
        norm = math.sqrt(sum(v * v for v in vector)) or 1.0
        return [v / norm for v in vector]


def make_embedder(settings: Settings) -> Embedder:
    if settings.embedding_provider == "local":
        return LocalEmbedder(settings.embedding_model, settings.embedding_cache_dir)
    if settings.embedding_provider == "api":
        return ApiEmbedder(settings.embedding_api_url, settings.embedding_api_key, settings.embedding_api_model,
                           settings.embedding_api_size)
    if settings.embedding_provider == "hash":
        return HashEmbedder()
    raise ValueError(f"unknown embedding_provider {settings.embedding_provider!r} (local, api or hash)")


_embedder: Embedder | None = None


def init_embedder(embedder: Embedder) -> None:
    global _embedder
    _embedder = embedder


def get_embedder() -> Embedder:
    if _embedder is None:
        raise RuntimeError("embedder not initialised: call init_embedder() at startup")
    return _embedder


async def embed_one(text: str) -> list[float]:
    return (await get_embedder().embed([text]))[0]

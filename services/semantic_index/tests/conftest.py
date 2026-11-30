import time

import httpx
import pytest
from smarthire_common import testing  # also sets TESTCONTAINERS_RYUK_DISABLED like every suite

QDRANT_IMAGE = "qdrant/qdrant:v1.20.0"  # same pin as docker-compose.yml


@pytest.fixture(scope="session")
def qdrant_url():
    from testcontainers.core.container import DockerContainer

    container = DockerContainer(QDRANT_IMAGE).with_exposed_ports(6333).with_env("QDRANT__TELEMETRY_DISABLED", "true")
    with container:
        url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(6333)}"
        deadline = time.time() + 30
        while True:  # Qdrant's own readiness endpoint
            try:
                if httpx.get(f"{url}/readyz", timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.time() > deadline:
                raise RuntimeError("Qdrant test container did not become ready")
            time.sleep(0.5)
        yield url


@pytest.fixture
async def qdrant(qdrant_url):
    """A client on an EMPTY Qdrant (collections from earlier tests deleted)."""
    from app.repositories import vectors

    client = vectors.init_qdrant(qdrant_url)
    for c in (await client.get_collections()).collections:
        await client.delete_collection(c.name)
    yield client
    await vectors.close_qdrant()


@pytest.fixture(scope="session")
def redis_url():
    with testing.redis_container() as url:
        yield url


@pytest.fixture(scope="session")
def tokens():
    return testing.TokenFactory()  # users' tokens (Identity's role)


@pytest.fixture(scope="session")
def service_tokens():
    return testing.ServiceTokenFactory()  # the orchestrator's tokens for /internal/*


@pytest.fixture
def embedder():
    from app.services.embedding import HashEmbedder, init_embedder

    hashed = HashEmbedder()
    init_embedder(hashed)
    return hashed


@pytest.fixture
def make_client(qdrant, qdrant_url, redis_url, tokens, service_tokens):
    """The whole service on an empty Qdrant, with a hash embedder and FAKE peer services (a handler function)."""
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app
    from app.services.embedding import HashEmbedder

    def build(handler=lambda request: httpx.Response(404)):
        testing.run(testing.flush_redis(redis_url))
        settings = Settings(qdrant_url=qdrant_url, redis_url=redis_url, candidate_url="http://candidate",
                            application_url="http://application", _env_file=None)
        return TestClient(create_app(settings, key_provider=tokens.key_provider,
                                     service_key_provider=service_tokens.key_provider, embedder=HashEmbedder(),
                                     transport=httpx.MockTransport(handler)))
    return build

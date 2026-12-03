"""Test infrastructure: real Postgres, Redis and MinIO in throwaway containers, schema built by the
real migrations. Every test starts with empty tables and an empty bucket."""

import os
from pathlib import Path

import pytest
from alembic import command
from smarthire_common import testing
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

# Placeholders for Settings() built outside the fixtures (alembic env.py); the fixtures use real test values
for _name, _value in {"DATABASE_URL": "postgresql+asyncpg://unused@localhost/unused", "S3_ACCESS_KEY": "unused",
                      "S3_SECRET_KEY": "unused"}.items():
    os.environ.setdefault(_name, _value)

SERVICE_DIR = Path(__file__).resolve().parents[1]
TABLES = ["candidates", "resumes", "outbox"]
BUCKET = "resumes"
# Same image as docker-compose.yml. Testcontainers' default (minio/minio) is no longer published.
MINIO_IMAGE = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"
# Throwaway container credentials, like the Postgres test password in smarthire_common.testing
S3_ACCESS_KEY, S3_SECRET_KEY = "test-access-key", "test-secret-key"


@pytest.fixture(scope="session")
def database_url():
    with testing.service_postgres("candidate") as url:
        yield url


@pytest.fixture(scope="session")
def migrated(database_url):
    # alembic/env.py builds Settings(), which requires the S3 keys too
    cfg = testing.alembic_config(
        SERVICE_DIR,
        database_url=database_url,
        schema="candidate",
        extra_env={"S3_ACCESS_KEY": S3_ACCESS_KEY, "S3_SECRET_KEY": S3_SECRET_KEY},
    )
    command.upgrade(cfg, "head")
    return cfg


@pytest.fixture
async def session(migrated, database_url):
    """A session connected as candidate_user, on freshly emptied tables."""
    await testing.truncate(database_url, TABLES)
    engine = create_async_engine(database_url)
    async with AsyncSession(engine, expire_on_commit=False) as s:
        yield s
    await engine.dispose()


# ---------- API tests: the real app, real Postgres + Redis + MinIO, tokens from a test key ----------


@pytest.fixture(scope="session")
def redis_url():
    with testing.redis_container() as url:
        yield url


@pytest.fixture(scope="session")
def minio():
    """A MinIO server and a client for it (tests use it to look inside the bucket)."""
    from testcontainers.community.minio import MinioContainer

    with MinioContainer(MINIO_IMAGE, access_key=S3_ACCESS_KEY, secret_key=S3_SECRET_KEY) as container:
        client = container.get_client()
        client.make_bucket(BUCKET)
        yield container.get_config()["endpoint"], client


@pytest.fixture
def bucket_objects(minio):
    """The keys currently in the bucket."""
    _, client = minio
    return lambda: sorted(obj.object_name for obj in client.list_objects(BUCKET, recursive=True))


@pytest.fixture(scope="session")
def tokens():
    return testing.TokenFactory()


@pytest.fixture
def settings(migrated, database_url, redis_url, minio):
    from app.config import Settings

    return Settings(
        database_url=database_url,
        redis_url=redis_url,
        s3_endpoint=minio[0],
        s3_access_key=S3_ACCESS_KEY,
        s3_secret_key=S3_SECRET_KEY,
        temporal_enabled=False,  # workflows are faked; events stay in the outbox table
        kafka_enabled=False,
        _env_file=None,
    )


@pytest.fixture
def activities(settings):
    from app.workflows.activities import CandidateActivities

    return CandidateActivities(settings)


@pytest.fixture
def workflows(activities):
    # The commit of ResumeProcessingWorkflow, exactly as the orchestrator calls it: our register_resume activity
    return testing.FakeWorkflows({"ResumeProcessingWorkflow": lambda i: activities.register_resume(i["resume"])})


def run_step(client, activity, *args):
    """Run one of our activities in the app's event loop (where its DB engine lives), as a worker would."""
    return client.portal.call(activity, *args)


@pytest.fixture
def client(settings, database_url, redis_url, minio, tokens, workflows):
    from fastapi.testclient import TestClient

    from app.main import create_app

    testing.run(testing.truncate(database_url, TABLES))
    testing.run(testing.flush_redis(redis_url))
    _, s3 = minio
    for obj in list(s3.list_objects(BUCKET, recursive=True)):
        s3.remove_object(BUCKET, obj.object_name)
    app = create_app(settings, key_provider=tokens.key_provider, workflows=workflows)
    with TestClient(app) as c:
        yield c

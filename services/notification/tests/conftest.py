"""Real Postgres (own user + schema, built by the real migrations) and Redis. Every test starts empty."""

import os
from pathlib import Path

import pytest
from alembic import command
from smarthire_common import db, testing

# A placeholder for Settings() built outside the fixtures (alembic env.py); the fixtures use real values
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://unused@localhost/unused")

SERVICE_DIR = Path(__file__).resolve().parents[1]
TABLES = ["notification_log", "in_app_notifications", "processed_events", "outbox"]


@pytest.fixture(scope="session")
def database_url():
    with testing.service_postgres("notification") as url:
        yield url


@pytest.fixture(scope="session")
def redis_url():
    with testing.redis_container() as url:
        yield url


@pytest.fixture(scope="session")
def migrated(database_url):
    cfg = testing.alembic_config(SERVICE_DIR, database_url=database_url, schema="notification")
    command.upgrade(cfg, "head")
    return cfg


@pytest.fixture
async def database(migrated, database_url, redis_url):
    from smarthire_common.redis import close_redis, init_redis

    await testing.truncate(database_url, TABLES)
    db.init_db(database_url)  # no app runs in these tests
    init_redis(redis_url)
    yield
    await close_redis()
    await db.close_db()


@pytest.fixture(scope="session")
def tokens():
    return testing.TokenFactory()


@pytest.fixture
def client(migrated, database_url, redis_url, tokens):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app

    testing.run(testing.truncate(database_url, TABLES))
    settings = Settings(database_url=database_url, redis_url=redis_url, kafka_enabled=False, sender_enabled=False,
                        _env_file=None)
    with TestClient(create_app(settings, key_provider=tokens.key_provider, mailer=lambda *a: None)) as c:
        yield c

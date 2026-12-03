from pathlib import Path

import pytest
from alembic import command
from smarthire_common import db, testing
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

SERVICE_DIR = Path(__file__).resolve().parents[1]
TABLES = ["facts", "processed_events"]


@pytest.fixture(scope="session")
def database_url():
    # Design v3.0: Compose's Postgres image with TimescaleDB (build it first: `docker compose build postgres`)
    with testing.service_postgres("analytics", timescale=True) as url:
        yield url


async def _pause_refresh_policies(database_url: str) -> None:
    """The hourly refresh of the continuous aggregates would materialize one test's facts and show them to the
    next. Paused, every per-day number is computed live from `facts` (materialized_only = false)."""
    engine = create_async_engine(database_url)
    async with engine.begin() as conn:
        await conn.execute(text("SELECT timescaledb.alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs"
                                " WHERE proc_name = 'policy_refresh_continuous_aggregate'"))
    await engine.dispose()


@pytest.fixture(scope="session")
def migrated(database_url):
    cfg = testing.alembic_config(SERVICE_DIR, database_url=database_url, schema="analytics")
    command.upgrade(cfg, "head")
    testing.run(_pause_refresh_policies(database_url))
    return cfg


@pytest.fixture
async def database(migrated, database_url):
    await testing.truncate(database_url, TABLES)
    db.init_db(database_url)  # no app runs in these tests
    yield
    await db.close_db()


@pytest.fixture(scope="session")
def redis_url():
    with testing.redis_container() as url:
        yield url


@pytest.fixture(scope="session")
def tokens():
    return testing.TokenFactory()


@pytest.fixture
def client(migrated, database_url, redis_url, tokens):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app

    testing.run(testing.truncate(database_url, TABLES))
    testing.run(testing.flush_redis(redis_url))
    settings = Settings(database_url=database_url, redis_url=redis_url, kafka_enabled=False, _env_file=None)
    with TestClient(create_app(settings, key_provider=tokens.key_provider)) as c:
        yield c

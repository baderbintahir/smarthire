"""Admin commands.

    docker compose exec analytics python -m app.cli refresh
        Refresh the continuous aggregates (the per-day series) over the WHOLE history now, instead of waiting
        for the hourly policy: e.g. after facts for old days were loaded. Metrics computed straight from
        `facts` (totals, rates) never need it.

There is no "rebuild" any more (design v3.0): there is no read model to rebuild, only the facts. To re-read
every event from Kafka into `facts` (the topics keep history forever): stop analytics, reset the group with
`kafka-consumer-groups.sh --group analytics --reset-offsets --to-earliest --all-topics --execute`, start it;
already stored facts are skipped by their ids.
"""

import argparse
import asyncio

from smarthire_common.db import close_db, get_engine, init_db
from smarthire_common.logging import setup_logging
from sqlalchemy import text

from app.config import Settings

AGGREGATES = ("applications_daily", "failures_daily", "ai_usage_daily")


async def refresh(settings: Settings) -> None:
    init_db(settings.database_url)
    try:
        # CALL refresh_continuous_aggregate can't run inside a transaction block: autocommit
        async with get_engine().connect() as conn:
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
            for name in AGGREGATES:
                await conn.execute(text(f"CALL timescaledb.refresh_continuous_aggregate('{name}', NULL, NULL)"))
    finally:
        await close_db()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m app.cli")
    parser.add_argument("command", choices=["refresh"])
    parser.parse_args()
    settings = Settings()
    setup_logging(f"{settings.service_name}-cli", settings.log_level)
    asyncio.run(refresh(settings))
    print(f"refreshed {', '.join(AGGREGATES)}")


if __name__ == "__main__":
    main()

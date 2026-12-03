"""The facts hypertable: insert once."""

from datetime import datetime

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.facts import Fact


async def is_fact_inserted(session: AsyncSession, *, fact_id: str, kind: str, occurred_at: datetime, data: dict) -> bool:
    """True if this fact is new; False if it was stored before (pk_facts = fact id + time)."""
    stmt = insert(Fact).values(fact_id=fact_id, kind=kind, occurred_at=occurred_at, data=data)
    result = await session.execute(stmt.on_conflict_do_nothing(index_elements=["fact_id", "occurred_at"])
                                   .returning(Fact.fact_id))
    return result.scalar_one_or_none() is not None

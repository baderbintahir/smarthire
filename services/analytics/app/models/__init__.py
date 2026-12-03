# Import every model module here so Alembic autogenerate can see them
from app.models.facts import Fact, FactKind, ProcessedEvent  # noqa: F401

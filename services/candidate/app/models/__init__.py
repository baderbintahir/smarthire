# Import every model module here so Alembic autogenerate can see them
from app.models.candidate import Candidate, Resume, ResumeStatus  # noqa: F401
from app.models.messaging import OutboxEvent  # noqa: F401

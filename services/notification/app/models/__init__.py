# Import every model module here so Alembic autogenerate can see them
from app.models.notification import (  # noqa: F401
    EmailStatus,
    InAppNotification,
    NotificationLog,
    OutboxEvent,
    ProcessedEvent,
)

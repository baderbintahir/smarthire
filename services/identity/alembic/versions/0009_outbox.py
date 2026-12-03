"""outbox again (design v3.0, Review 2): UserRegistered, RoleGranted, RoleRevoked go to Kafka for Analytics

Revision ID: 0009
Revises: 0008
Create Date: 2026-12-03
"""
from smarthire_common.migration_ops import create_outbox, drop_outbox

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    create_outbox()


def downgrade() -> None:
    drop_outbox()

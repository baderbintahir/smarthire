"""outbox again (design v3.0, Review 2): application events for Analytics and Notification

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-03
"""
from smarthire_common.migration_ops import create_outbox, drop_outbox

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    create_outbox()


def downgrade() -> None:
    drop_outbox()

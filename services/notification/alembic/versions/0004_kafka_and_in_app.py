"""templates move to files; in-app notifications; email retry timing; outbox + processed_events back
(design v3.0, Review 2: Notification consumes events from Kafka instead of SendEmailWorkflow)

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-03
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql
from smarthire_common.migration_ops import create_outbox, create_processed_events, drop_outbox, drop_processed_events

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Templates are files now (app/templates/*.txt): no FK, no table
    op.drop_constraint("fk_notification_log_template_code_notification_templates", "notification_log", type_="foreignkey")
    op.drop_table("notification_templates")

    op.add_column("notification_log", sa.Column("next_attempt_at", sa.DateTime(timezone=True),
                                                server_default=sa.text("now()"), nullable=False))
    op.create_index("ix_notification_log_due", "notification_log", ["next_attempt_at"],
                    postgresql_where=sa.text("status = 'QUEUED'"))

    op.create_table(
        "in_app_notifications",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("notification_key", sa.Text(), nullable=False),
        sa.Column("user_id", sa.Uuid(), nullable=False),
        sa.Column("template_code", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("link", postgresql.JSONB(), server_default=sa.text("'{}'"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("read_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id", name="pk_in_app_notifications"),
        sa.UniqueConstraint("notification_key", name="uq_in_app_notifications_notification_key"),
    )
    op.create_index("ix_in_app_notifications_user_created", "in_app_notifications",
                    ["user_id", sa.text("created_at DESC"), sa.text("id DESC")])
    op.create_index("ix_in_app_notifications_unread", "in_app_notifications", ["user_id"],
                    postgresql_where=sa.text("read_at IS NULL"))

    create_processed_events()
    create_outbox()


TEMPLATES = [  # 0001's seed, to restore the table on downgrade
    ("APPLICATION_RECEIVED", "We received your application for {job_title}",
     "Hello,\n\nThank you for applying for {job_title}. We will let you know as soon as there is news.\n\n- SmartHire"),
    ("STAGE_CHANGED", "Your application for {job_title}: {to_stage}",
     "Hello,\n\nYour application for {job_title} has moved to the {to_stage} stage.\n\n- SmartHire"),
    ("DECISION_MADE", "An update on your application for {job_title}", "Hello,\n\n{decision_message}\n\n- SmartHire"),
    ("JOB_READY", "Your job \"{job_title}\" is live",
     "Hello,\n\nYour job \"{job_title}\" has been published and is accepting applications.\n\n- SmartHire"),
    ("JOB_PUBLISH_FAILED", "Your job could not be published",
     "Hello,\n\nWe could not publish your job: {reason}\nPlease try publishing it again.\n\n- SmartHire"),
]


def downgrade() -> None:
    drop_outbox()
    drop_processed_events()
    op.drop_index("ix_in_app_notifications_unread", table_name="in_app_notifications")
    op.drop_index("ix_in_app_notifications_user_created", table_name="in_app_notifications")
    op.drop_table("in_app_notifications")
    op.drop_index("ix_notification_log_due", table_name="notification_log")
    op.drop_column("notification_log", "next_attempt_at")
    templates = op.create_table(
        "notification_templates",
        sa.Column("code", sa.Text(), nullable=False),
        sa.Column("subject", sa.Text(), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.PrimaryKeyConstraint("code", name="pk_notification_templates"),
    )
    op.bulk_insert(templates, [{"code": c, "subject": s, "body": b} for c, s, b in TEMPLATES])
    op.create_foreign_key("fk_notification_log_template_code_notification_templates", "notification_log",
                          "notification_templates", ["template_code"], ["code"])

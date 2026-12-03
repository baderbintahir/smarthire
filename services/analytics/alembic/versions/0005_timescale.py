"""facts as a TimescaleDB hypertable, continuous aggregates, processed_events; projections dropped
(design v3.0, Review 2: metrics are computed from the facts, which now arrive from Kafka)

Needs the extension, installed by infra/postgres/extensions.sql (superuser) in the `timescaledb` schema.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-03
"""
import sqlalchemy as sa
from alembic import op
from smarthire_common.migration_ops import (
    column_to_enum,
    create_enum,
    create_processed_events,
    drop_enum,
    drop_processed_events,
)

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

PROJECTIONS = ("metric_counters", "applications_daily", "job_application_counts", "candidate_application_counts",
               "application_timeline", "failures_daily", "ai_usage_daily", "published_jobs")

# One row per day (and source / role + intent): what the dashboard's time series read. Each is a
# continuous aggregate: TimescaleDB stores the per-day counts and refreshes them on a schedule; with
# materialized_only = false, rows newer than the last refresh are added live, so a fact counts at once
AGGREGATES = {
    "applications_daily": """
        SELECT timescaledb.time_bucket(INTERVAL '1 day', occurred_at) AS day, count(*) AS count
        FROM facts WHERE kind = 'ApplicationSubmitted' GROUP BY 1""",
    # "Failed Workflows / System Errors": failed publishing + every reported SystemFailure, by source
    "failures_daily": """
        SELECT timescaledb.time_bucket(INTERVAL '1 day', occurred_at) AS day,
               CASE WHEN kind = 'JobPublishFailed' THEN 'job_publishing_workflow' ELSE data->>'source' END AS source,
               count(*) AS count
        FROM facts WHERE kind IN ('SystemFailure', 'JobPublishFailed') GROUP BY 1, 2""",
    # Part B "AI Assistant Usage": questions per day, by who asked (role) and what about (intent)
    "ai_usage_daily": """
        SELECT timescaledb.time_bucket(INTERVAL '1 day', occurred_at) AS day, data->>'role' AS role,
               data->>'intent' AS intent, count(*) AS count
        FROM facts WHERE kind = 'AssistantQueryCompleted' GROUP BY 1, 2, 3""",
}


def upgrade() -> None:
    for table in PROJECTIONS:  # replaced by queries over the facts (app/repositories/metrics.py)
        op.drop_table(table)
    drop_enum("ai_usage_kind")
    drop_enum("user_role")

    # A hypertable's unique constraints must contain the time column
    op.drop_constraint("pk_facts", "facts", type_="primary")
    op.create_primary_key("pk_facts", "facts", ["fact_id", "occurred_at"])
    op.create_index("ix_facts_kind_occurred_at", "facts", ["kind", "occurred_at"])
    # migrate_data: the facts already recorded move into chunks; our own indexes, not TimescaleDB's defaults
    op.execute("SELECT timescaledb.create_hypertable('facts', timescaledb.by_range('occurred_at', INTERVAL '30 days'),"
               " create_default_indexes => false, migrate_data => true)")

    for name, query in AGGREGATES.items():
        op.execute(f"CREATE MATERIALIZED VIEW {name} WITH (timescaledb.continuous, timescaledb.materialized_only = false)"
                   f" AS {query} WITH NO DATA")
        # Refresh everything older than an hour, every hour (tiny data; a late fact in an old day is fixed then)
        op.execute(f"SELECT timescaledb.add_continuous_aggregate_policy('{name}', start_offset => NULL,"
                   " end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour')")

    create_processed_events()


def downgrade() -> None:
    drop_processed_events()
    for name in AGGREGATES:
        op.execute(f"DROP MATERIALIZED VIEW {name}")

    # A hypertable can't be turned back into a plain table: copy the rows into a new one
    op.execute("CREATE TABLE facts_plain (LIKE facts INCLUDING DEFAULTS)")
    op.execute("INSERT INTO facts_plain SELECT * FROM facts")
    op.drop_table("facts")
    op.rename_table("facts_plain", "facts")
    op.create_primary_key("pk_facts", "facts", ["fact_id"])
    op.create_index("ix_facts_occurred_at", "facts", ["occurred_at"])

    # The projections of 0001 (with 0004's enums), empty: a rebuild refills them
    def count() -> sa.Column:
        return sa.Column("count", sa.Integer(), server_default=sa.text("0"), nullable=False)

    op.create_table(
        "metric_counters",
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("value", sa.BigInteger(), server_default=sa.text("0"), nullable=False),
        sa.PrimaryKeyConstraint("name", name="pk_metric_counters"),
        sa.CheckConstraint("value >= 0", name=op.f("ck_metric_counters_value_non_negative")),
    )
    op.create_table("applications_daily", sa.Column("day", sa.Date(), nullable=False), count(),
                    sa.PrimaryKeyConstraint("day", name="pk_applications_daily"))
    op.create_table("job_application_counts", sa.Column("job_id", sa.Uuid(), nullable=False),
                    sa.Column("title", sa.Text(), nullable=False), count(),
                    sa.PrimaryKeyConstraint("job_id", name="pk_job_application_counts"))
    op.create_index("ix_job_application_counts_count", "job_application_counts", [sa.text("count DESC")])
    op.create_table("candidate_application_counts", sa.Column("candidate_id", sa.Uuid(), nullable=False), count(),
                    sa.PrimaryKeyConstraint("candidate_id", name="pk_candidate_application_counts"))
    op.create_table(
        "application_timeline",
        sa.Column("application_id", sa.Uuid(), nullable=False),
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("candidate_id", sa.Uuid(), nullable=False),
        sa.Column("submitted_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("interview_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("hired_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("application_id", name="pk_application_timeline"),
    )
    op.create_table("failures_daily", sa.Column("day", sa.Date(), nullable=False),
                    sa.Column("source", sa.Text(), nullable=False), count(),
                    sa.PrimaryKeyConstraint("day", "source", name="pk_failures_daily"))
    op.create_table("ai_usage_daily", sa.Column("day", sa.Date(), nullable=False), sa.Column("role", sa.Text(), nullable=False),
                    sa.Column("kind", sa.Text(), nullable=False), count(),
                    sa.PrimaryKeyConstraint("day", "role", "kind", name="pk_ai_usage_daily"))
    op.create_table("published_jobs", sa.Column("job_id", sa.Uuid(), nullable=False),
                    sa.Column("first_published_at", sa.DateTime(timezone=True), nullable=False),
                    sa.PrimaryKeyConstraint("job_id", name="pk_published_jobs"))
    create_enum("user_role", ("CANDIDATE", "RECRUITER", "ADMIN"))
    create_enum("ai_usage_kind", ("QUERY", "SUMMARY"))
    column_to_enum("ai_usage_daily", "role", "user_role")
    column_to_enum("ai_usage_daily", "kind", "ai_usage_kind")

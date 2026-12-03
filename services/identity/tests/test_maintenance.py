"""Step 14.3b: Identity's retention jobs. Only the outbox (back in design v3.0): refresh sessions live in
Redis and expire by TTL (v1.2)."""

from app import maintenance


def test_only_the_outbox_job_remains():
    assert [job.name for job in maintenance.JOBS] == ["outbox"]

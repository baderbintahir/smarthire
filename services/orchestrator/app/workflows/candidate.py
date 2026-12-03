"""Candidate's workflow (design v3.0, flow W9). Started by Candidate by name.

ResumeProcessingWorkflow   id workflow_id("resume", resume id)
    commit: register_resume (candidate-tq)  ->  parse_resume (resume-tq, the candidate-parser container)  ->
    index_resume (semantic-tq). Parser down for an hour or indexing given up: record_resume_failure
    (candidate-tq) writes a SystemFailure, counted by Analytics
The file is already in MinIO when the workflow starts; only its object key travels through Temporal
(payloads are limited to about 2 MB, and files have no business in a workflow history)."""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

from app.workflows.base import CANDIDATE, COMMIT_RETRY, RESUME_PARSER, SEMANTIC, CommitFirst, business_error, step

FAILURE_RETRY = RetryPolicy(initial_interval=timedelta(seconds=2), maximum_interval=timedelta(seconds=60))


@workflow.defn
class ResumeProcessingWorkflow(CommitFirst):
    @workflow.run
    async def run(self, params: dict) -> str:
        if not await self.is_commit_accepted():
            return "REJECTED"
        resume_id = self.committed["id"]
        try:
            # Parsing a big PDF takes seconds: a generous per-attempt timeout, and give up after an hour
            # of the parser being down (the resume stays UPLOADED and can be uploaded again)
            await step("parse_resume", RESUME_PARSER, resume_id, timeout_seconds=120, give_up_after=timedelta(hours=1))
        except ActivityError as err:
            if business_error(err) is not None:
                return "UNREADABLE"  # 422: the file can't be read; the resume is FAILED with the reason
            await step("record_resume_failure", CANDIDATE, resume_id, "resume_parser", retry=FAILURE_RETRY)
            return "PARSER_UNAVAILABLE"
        try:
            # Phase 15: the resume becomes searchable by meaning. Not needed to apply or be scored (Scoring
            # uses the rule-based score alone without it), so giving up after an hour only loses search
            await step("index_resume", SEMANTIC, resume_id, give_up_after=timedelta(hours=1))
        except ActivityError:
            await step("record_resume_failure", CANDIDATE, resume_id, "semantic_index", retry=FAILURE_RETRY)
            return "PARSED_NOT_INDEXED"
        return "PARSED"

    @workflow.update
    async def commit(self, params: dict) -> dict:
        return await self.run_commit(
            lambda: step("register_resume", CANDIDATE, params["resume"], retry=COMMIT_RETRY))

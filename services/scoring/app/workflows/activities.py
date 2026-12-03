"""Scoring's activity (design v3.0): ApplicationWorkflow's score_application step, run HERE on scoring-tq;
the orchestrator's workflow calls it by name only.

A business "no" (422 CANNOT_SCORE: no resume, unreadable resume, unknown job) is final: the workflow marks
the score PENDING_MANUAL. Anything else (resume not parsed yet, a peer down) is retried by Temporal."""

from smarthire_common.activities import step

from app.services import scoring


class ScoringActivities:
    def __init__(self, settings) -> None:
        self._settings = settings

    @step("score_application")
    async def score_application(self, request: dict) -> dict:
        return await scoring.score_application(request["application_id"], request["candidate_id"], request["job_id"],
                                               request.get("min_experience_years"),
                                               semantic_weight=self._settings.semantic_weight)

    def all(self) -> list:
        return [self.score_application]

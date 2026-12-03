"""Job enrichment's activities (design v3.0): JobPublishingWorkflow's steps on the structured jobs, run HERE
on enrichment-tq; the orchestrator's workflow calls them by name only.

    build_structured_job    skills + sections of one job version (an upsert by "<job_id>:<version>")
    delete_structured_job   its compensation when publishing fails later

Both are safe to run twice: the same version is rewritten, deleting what is gone is fine."""

from smarthire_common.activities import step

from app.services import enrichment


class EnrichmentActivities:
    @step("build_structured_job")
    async def build_structured_job(self, job_id: str, version: int, description: str, required_skills: list[str]) -> dict:
        return await enrichment.build(job_id, version, description, required_skills)

    @step("delete_structured_job")
    async def delete_structured_job(self, job_id: str, version: int) -> dict:
        await enrichment.remove(job_id, version)
        return {}

    def all(self) -> list:
        return [self.build_structured_job, self.delete_structured_job]

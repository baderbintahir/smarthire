"""The semantic index's activities (design v3.0): workflow steps that write vectors, run HERE on semantic-tq;
the orchestrator's workflows call them by name only.

    index_job_vector    JobPublishingWorkflow: the job version as a vector (before the job is READY)
    delete_job_vector   its compensation when publishing fails later
    close_job_vectors   JobClosingWorkflow: closed jobs leave retrieval
    index_resume        ResumeProcessingWorkflow: the parsed resume's chunks

All are safe to run twice: point ids come from the data (uuid5), deletes only remove older versions."""

from smarthire_common.activities import step

from app.services import indexing


class SemanticActivities:
    @step("index_job_vector")
    async def index_job_vector(self, job_id: str, version: int, content: dict) -> dict:
        return await indexing.index_job(job_id, version, recruiter_id=content["recruiter_id"], title=content["title"],
                                        description=content["description"], required_skills=content["required_skills"])

    @step("delete_job_vector")
    async def delete_job_vector(self, job_id: str, version: int) -> dict:
        await indexing.delete_job_version(job_id, version)
        return {}

    @step("close_job_vectors")
    async def close_job_vectors(self, job_id: str) -> dict:
        return await indexing.close_job(job_id)

    @step("index_resume")
    async def index_resume(self, resume_id: str) -> dict:
        return await indexing.index_resume(resume_id)

    def all(self) -> list:
        return [self.index_job_vector, self.delete_job_vector, self.close_job_vectors, self.index_resume]

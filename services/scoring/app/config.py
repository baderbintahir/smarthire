from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "scoring"
    port: int = 8006
    mongo_url: str = "mongodb://localhost:27017/?directConnection=true"  # mongo:27017 in Compose
    mongo_database: str = "scoring"  # this service's own database
    candidate_url: str = "http://candidate:8004"  # internal API: parsed resumes
    enrichment_url: str = "http://job_enrichment:8003"  # internal API: structured jobs
    semantic_url: str = "http://semantic_index:8009"  # internal API: resume-to-job similarity (Phase 15)
    # Share of the final score that comes from meaning (Step 15.6); the rest is the rule-based score
    semantic_weight: float = 0.2

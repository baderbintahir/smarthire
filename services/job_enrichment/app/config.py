from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "job_enrichment"
    port: int = 8003
    activity_task_queue: str = "enrichment-tq"  # design v3.0: where this service runs its activities
    mongo_url: str = "mongodb://localhost:27017"  # mongodb://mongo:27017 in Compose
    mongo_database: str = "enrichment"  # this service's own database (database per service)

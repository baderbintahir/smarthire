from smarthire_common.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    service_name: str = "orchestrator"
    port: int = 8012
    # Design v3.0: the orchestrator runs WORKFLOWS only, on `workflow_task_queue` (orchestrator-tq, from the
    # base settings). Their steps are activities in the services that own the data, on their own queues

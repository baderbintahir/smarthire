"""Every workflow the orchestrator defines (design v3.0). Services start them by these class NAMES."""

from app.workflows.application import ApplicationActionWorkflow, ApplicationWorkflow
from app.workflows.assistant import AssistantRankingWorkflow
from app.workflows.candidate import ResumeProcessingWorkflow
from app.workflows.identity import RegistrationWorkflow, RoleChangeWorkflow
from app.workflows.job import JobClosingWorkflow, JobPublishingWorkflow

WORKFLOWS: list = [RegistrationWorkflow, RoleChangeWorkflow, ResumeProcessingWorkflow, JobPublishingWorkflow,
                   JobClosingWorkflow, ApplicationWorkflow, ApplicationActionWorkflow, AssistantRankingWorkflow]

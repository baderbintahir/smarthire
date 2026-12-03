"""Workflow ids (design v3.0, Review 2): UUIDs made FROM the action's natural key.

    workflow_id("application", job_id, candidate_id)  ->  "5b0f...-..."  (uuid5)

uuid5 is a hash: the same kind + key always gives the same UUID. So two requests for the same thing
(a double click, a client retry, a second apply to the same job) still meet in the same workflow and
Temporal still refuses to run it twice, while the id itself is a plain UUID with no readable data.

Standard library only: workflow code (the orchestrator's sandbox) imports this too, to signal a workflow
whose id it can rebuild from the key."""

import uuid

# Fixed forever: changing it changes every id, and running workflows could no longer be found
NAMESPACE = uuid.UUID("6f1c2a3e-8d4b-5e7f-9a10-5d3c8b2e4f61")


def workflow_id(kind: str, *key: object) -> str:
    return str(uuid.uuid5(NAMESPACE, ":".join([kind, *(str(part) for part in key)])))

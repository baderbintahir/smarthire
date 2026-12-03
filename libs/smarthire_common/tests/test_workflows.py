"""Design v3.0 helpers: uuid5 workflow ids and the activity error contract. WorkflowStarter itself is
tested against a real Temporal dev server in the orchestrator's suite."""

import uuid

import pytest
from temporalio.exceptions import ApplicationError

from smarthire_common.activities import BUSINESS_ERROR, as_app_error, step
from smarthire_common.errors import AppError, ConflictError, ServiceUnavailableError
from smarthire_common.workflow_ids import workflow_id


def test_workflow_id_is_a_uuid_and_the_same_key_gives_the_same_id():
    job, candidate = uuid.uuid4(), uuid.uuid4()
    first = workflow_id("application", job, candidate)
    assert uuid.UUID(first).version == 5
    assert workflow_id("application", str(job), str(candidate)) == first  # str or UUID: same id
    assert workflow_id("application", candidate, job) != first  # order matters
    assert workflow_id("withdraw", job, candidate) != first  # the kind is part of the key


@step("sample_step")
async def sample_step(error: Exception | None) -> dict:
    if error is not None:
        raise error
    return {"ok": True}


async def test_a_business_no_becomes_a_non_retryable_error_with_its_answer():
    assert await sample_step(None) == {"ok": True}
    with pytest.raises(ApplicationError) as caught:
        await sample_step(ConflictError("Already applied", code="ALREADY_APPLIED", details={"x": 1}))
    err = caught.value
    assert err.type == BUSINESS_ERROR and err.non_retryable
    assert err.details[0] == {"status": 409, "code": "ALREADY_APPLIED", "message": "Already applied", "details": {"x": 1}}
    back = as_app_error(err)  # what the caller of the workflow gets
    assert (back.http_status, back.code, back.details) == (409, "ALREADY_APPLIED", {"x": 1})


@pytest.mark.parametrize("error", [ServiceUnavailableError("db down"), AppError("slow", http_status=429),
                                   RuntimeError("bug")])
async def test_anything_else_is_raised_as_is_so_temporal_retries_it(error):
    with pytest.raises(type(error)):
        await sample_step(error)

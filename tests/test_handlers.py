"""Another project's job types: checked at the start, and never able to stop the worker."""

from collections.abc import Awaitable, Callable

import pytest
from pydantic import BaseModel, JsonValue, ValidationError

from distributed_cloud_scheduler.tasks import (
    BUILT_IN_HANDLERS,
    TaskError,
    execute_task,
    validate_handlers,
)


async def greet(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    return {"greeting": f"Hello {payload['name']}", "attempt": attempt}


def not_async(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    return {}


class CallableHandler:
    async def __call__(self, payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        return {"called": True}


@pytest.mark.asyncio
async def test_own_handler_gets_payload_and_attempt() -> None:
    result = await execute_task("greet", {"name": "Ada"}, 2, handlers={"greet": greet})
    assert result == {"greeting": "Hello Ada", "attempt": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("job_type", "handlers"),
    [("greet", BUILT_IN_HANDLERS), ("calculation", {"greet": greet})],
)
async def test_job_type_without_a_handler_fails_permanently(
    job_type: str, handlers: dict[str, Callable[..., Awaitable[dict[str, JsonValue]]]]
) -> None:
    with pytest.raises(TaskError) as caught:
        await execute_task(job_type, {"numbers": [1]}, 1, handlers=handlers)
    assert (caught.value.code, caught.value.retryable) == ("unknown_task", False)


def test_built_in_job_types_stay_the_default() -> None:
    assert set(BUILT_IN_HANDLERS) == {"calculation", "sleep", "controlled_failure"}


def test_valid_handlers_are_accepted() -> None:
    handlers = {"greet": greet, "call_me_2": CallableHandler()}
    assert validate_handlers(handlers) == handlers


@pytest.mark.parametrize("name", ["", "Greet", "2greet", "say-hello", "greet\n", "a" * 65])
def test_job_type_names_the_database_would_refuse_are_rejected(name: str) -> None:
    with pytest.raises(ValueError, match="Invalid job type"):
        validate_handlers({name: greet})


def test_missing_and_non_async_handlers_are_rejected() -> None:
    with pytest.raises(ValueError, match="at least one job type"):
        validate_handlers({})
    with pytest.raises(ValueError, match="'greet' must be an async function"):
        validate_handlers({"greet": not_async})  # type: ignore[dict-item]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "result", [None, "text", ["list"], {"number": float("nan")}, {"text": "x" * 70_000}]
)
async def test_result_that_cannot_be_saved_is_a_permanent_error(result: object) -> None:
    async def handler(payload: dict[str, JsonValue], attempt: int) -> object:
        return result

    with pytest.raises(TaskError) as caught:
        await execute_task("report", {}, 1, handlers={"report": handler})  # type: ignore[dict-item]
    assert (caught.value.code, caught.value.retryable) == ("invalid_result", False)


@pytest.mark.asyncio
async def test_validation_error_inside_own_handler_is_not_blamed_on_the_payload() -> None:
    """A handler may check an answer from elsewhere, which can be fine the next time."""

    class Answer(BaseModel):
        number: int

    async def handler(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        return {"number": Answer.model_validate({"number": "broken"}).number}

    with pytest.raises(ValidationError):
        await execute_task("ask", {}, 1, handlers={"ask": handler})


@pytest.mark.parametrize("code", ["", "Not Found", "a" * 65, "secret: hunter2", "gone\n"])
def test_error_code_must_be_an_identifier(code: str) -> None:
    with pytest.raises(ValueError, match="lowercase identifier"):
        TaskError(code, retryable=False)

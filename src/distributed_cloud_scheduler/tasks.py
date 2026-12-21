"""Job types: the three built-in handlers, and the rules for another project's own."""

import asyncio
import inspect
import re
from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError

from distributed_cloud_scheduler.jobs import JOB_TYPE_PATTERN, validate_json_object

# A handler gets the job's payload and the attempt number (1, 2, ...) and returns the result.
type Handler = Callable[[dict[str, JsonValue], int], Awaitable[dict[str, JsonValue]]]

Number = Annotated[int | float, Field(ge=-1_000_000_000, le=1_000_000_000, allow_inf_nan=False)]


class TaskError(Exception):
    """A safe classification; error messages and submitted payloads are not persisted."""

    def __init__(self, code: str, retryable: bool) -> None:
        # The code is stored and logged, so a free text with private details is refused.
        if re.fullmatch(r"[a-z][a-z0-9_]{0,63}", code) is None:
            raise ValueError("code must be a lowercase identifier between 1 and 64 characters")
        super().__init__(code)
        self.code = code
        self.retryable = retryable


class CalculationPayload(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    numbers: list[Number] = Field(max_length=1000)


class SleepPayload(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    seconds: float = Field(ge=0, le=10, allow_inf_nan=False)


class ControlledFailurePayload(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    fail_until_attempt: int = Field(ge=0, le=20)


def _validated[PayloadT: BaseModel](
    model: type[PayloadT], payload: dict[str, JsonValue]
) -> PayloadT:
    """Repeating a job can't repair its payload, so an invalid one fails for good."""
    try:
        return model.model_validate(payload)
    except ValidationError:
        raise TaskError("invalid_payload", retryable=False) from None


async def _calculation(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    return {"sum": sum(_validated(CalculationPayload, payload).numbers)}


async def _sleep(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    seconds = _validated(SleepPayload, payload).seconds
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds}


async def _controlled_failure(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    if attempt <= _validated(ControlledFailurePayload, payload).fail_until_attempt:
        raise TaskError("controlled_failure", retryable=True)
    return {"attempt": attempt}


BUILT_IN_HANDLERS: Mapping[str, Handler] = MappingProxyType(
    {
        "calculation": _calculation,
        "sleep": _sleep,
        "controlled_failure": _controlled_failure,
    }
)


def validate_handlers(handlers: Mapping[str, Handler]) -> dict[str, Handler]:
    """Find a wrong registration when the worker starts, not when the first job fails."""
    if not handlers:
        raise ValueError("handlers must contain at least one job type")
    for job_type, handler in handlers.items():
        if (
            not isinstance(job_type, str)
            or len(job_type) > 64
            or re.fullmatch(JOB_TYPE_PATTERN, job_type) is None
        ):
            raise ValueError(
                f"Invalid job type {job_type!r}: use 1-64 lowercase letters, digits or _, "
                "starting with a letter"
            )
        if not (
            inspect.iscoroutinefunction(handler)
            or inspect.iscoroutinefunction(getattr(handler, "__call__", None))  # noqa: B004
        ):
            raise ValueError(f"The handler for {job_type!r} must be an async function")
    return dict(handlers)


async def execute_task(
    job_type: str,
    payload: dict[str, JsonValue],
    attempt: int,
    *,
    handlers: Mapping[str, Handler] = BUILT_IN_HANDLERS,
) -> dict[str, JsonValue]:
    """Run the handler registered for this job type and return its bounded JSON result."""
    handler = handlers.get(job_type)
    if handler is None:
        raise TaskError("unknown_task", retryable=False)
    result = await handler(payload, attempt)
    try:
        return validate_json_object(result, "result metadata")
    except ValueError:
        # Saving it would fail too, and would stop the whole worker instead of one job.
        raise TaskError("invalid_result", retryable=False) from None

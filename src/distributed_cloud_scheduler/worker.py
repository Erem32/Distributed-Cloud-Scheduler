"""Bounded local workers with fenced completion and coordinated shutdown."""

import argparse
import asyncio
import logging
import signal
from collections.abc import Mapping
from time import perf_counter
from types import FrameType
from typing import Literal

from pydantic import JsonValue
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from distributed_cloud_scheduler.__main__ import create_event_loop
from distributed_cloud_scheduler.config import Settings
from distributed_cloud_scheduler.database import Database
from distributed_cloud_scheduler.execution import (
    Claim,
    claim_pending,
    complete_claim,
    has_due_work,
    recover_expired,
)
from distributed_cloud_scheduler.observability import METRICS, Service, log_event
from distributed_cloud_scheduler.tasks import (
    Handler,
    TaskError,
    execute_task,
    validate_handlers,
)

logger = logging.getLogger(__name__)


async def execute_claim(
    database: Database,
    claim: Claim,
    settings: Settings,
    *,
    service: Literal["worker", "push_worker"] = "worker",
    handlers: Mapping[str, Handler] | None = None,
) -> bool:
    """Execute outside a DB transaction, then commit only for this live owner."""
    result: dict[str, JsonValue] | None = None
    error: dict[str, JsonValue] | None = None
    started = perf_counter()
    METRICS.adjust_active(service, 1)
    try:
        execution_timeout = asyncio.timeout(settings.worker_task_timeout_seconds)
        try:
            async with execution_timeout:
                if handlers is None:
                    result = await execute_task(claim.type, claim.payload, claim.attempt_count)
                else:
                    result = await execute_task(
                        claim.type, claim.payload, claim.attempt_count, handlers=handlers
                    )
        except TaskError as failure:
            error = {"code": failure.code, "retryable": failure.retryable}
        except TimeoutError:
            error = {
                "code": "task_timeout" if execution_timeout.expired() else "internal_error",
                "retryable": True,
            }
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is None or current.cancelling():
                raise
            # Nobody asked this worker to stop: something inside the handler was cancelled.
            error = {"code": "internal_error", "retryable": True}
        except Exception:
            # An unexpected handler error must not expose its text or submitted data.
            error = {"code": "internal_error", "retryable": True}
        duration = perf_counter() - started
        committed = await complete_claim(
            database,
            claim,
            result=result,
            error=error,
            retry_policy=settings.execution_retry_policy,
        )
        if committed:
            _record_attempt(claim, service, result, error, duration)
        return committed
    except asyncio.CancelledError:
        duration = perf_counter() - started
        try:
            async with asyncio.timeout(settings.database_connect_timeout_seconds + 1):
                committed = await complete_claim(
                    database,
                    claim,
                    error={"code": "cancelled", "retryable": True},
                    retry_policy=settings.execution_retry_policy,
                )
            if committed:
                _record_attempt(
                    claim, service, None, {"code": "cancelled", "retryable": True}, duration
                )
        except (SQLAlchemyError, OSError, TimeoutError, asyncio.CancelledError):
            # If cleanup cannot reach PostgreSQL, lease recovery handles the lost owner.
            pass
        raise
    finally:
        METRICS.adjust_active(service, -1)


def _record_attempt(
    claim: Claim,
    service: Service,
    result: dict[str, JsonValue] | None,
    error: dict[str, JsonValue] | None,
    duration: float,
) -> None:
    """Record only outcomes committed by the current fenced owner."""
    if result is not None:
        status = "SUCCEEDED"
    elif error is not None and error.get("retryable") is True:
        status = "RETRY_WAIT" if claim.attempt_count < claim.max_attempts else "DEAD_LETTERED"
    else:
        status = "FAILED"
    outcome = status.lower()
    METRICS.increment("job_attempts_total", service=service, outcome=outcome)
    METRICS.observe("job_attempt_duration_seconds", duration, service=service)
    if status == "RETRY_WAIT":
        METRICS.increment("job_retries_total", service=service)
    elif status == "DEAD_LETTERED":
        METRICS.increment("job_dead_lettered_total", service=service)
    code = error.get("code") if error is not None else None
    log_event(
        "job_attempt_completed",
        service,
        job_id=str(claim.id),
        task_type=claim.type,
        attempt=claim.attempt_count,
        status=status,
        duration_seconds=duration,
        error_code=code if isinstance(code, str) else None,
    )


async def run_once(
    database: Database,
    settings: Settings,
    *,
    stop_event: asyncio.Event | None = None,
    handlers: Mapping[str, Handler] | None = None,
) -> bool:
    """Inspect expired ownership and process at most one pending job."""
    if stop_event is not None and stop_event.is_set():
        return False
    await recover_expired(database, retry_policy=settings.execution_retry_policy)
    if stop_event is not None and stop_event.is_set():
        return False
    claim = await claim_pending(database, lease_seconds=settings.worker_lease_seconds)
    if claim is None:
        return False
    await execute_claim(database, claim, settings, handlers=handlers)
    return True


async def _wait_for_next_poll(settings: Settings, stop_event: asyncio.Event) -> None:
    """Sleep for one polling interval, or less if the worker is asked to stop."""
    try:
        async with asyncio.timeout(settings.worker_poll_interval_seconds):
            await stop_event.wait()
    except TimeoutError:
        pass


async def _worker_loop(
    database: Database,
    settings: Settings,
    stop_event: asyncio.Event,
    *,
    once: bool,
    handlers: Mapping[str, Handler] | None,
) -> None:
    if once:
        await run_once(database, settings, stop_event=stop_event, handlers=handlers)
        return
    while not stop_event.is_set():
        try:
            worked = await run_once(database, settings, stop_event=stop_event, handlers=handlers)
        except (OperationalError, SQLAlchemyTimeoutError):
            logger.warning("Database connection unavailable; retrying after polling interval.")
            worked = False
        if not worked:
            await _wait_for_next_poll(settings, stop_event)


async def _drain_loop(
    database: Database,
    settings: Settings,
    stop_event: asyncio.Event,
    *,
    handlers: Mapping[str, Handler] | None,
    busy: set[int],
    slot: int,
) -> None:
    """Work until nothing is due. `busy` holds the loops that may be running a job."""
    while not stop_event.is_set():
        busy.add(slot)
        try:
            worked = await run_once(database, settings, stop_event=stop_event, handlers=handlers)
            busy.discard(slot)
            # While another loop has a job, new work can still arrive: stay and help.
            if not worked and not busy and not await has_due_work(database):
                return
        except (OperationalError, SQLAlchemyTimeoutError):
            busy.discard(slot)
            # Failing here would cancel the other loops' jobs. The last loop reports it.
            if not busy:
                raise
            logger.warning("Database connection unavailable; retrying after polling interval.")
            worked = False
        finally:
            busy.discard(slot)
        if not worked:
            await _wait_for_next_poll(settings, stop_event)


async def run_worker(
    settings: Settings,
    *,
    handlers: Mapping[str, Handler] | None = None,
    once: bool = False,
    drain: bool = False,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Share an engine across bounded loops; finish all children before disposing it.

    `handlers` replaces the built-in job types with another project's own.
    `drain` returns as soon as nothing is due: no new job, no retry whose time has
    come and no job whose worker died. It doesn't wait for a retry in the future.
    """
    if once and drain:
        raise ValueError("Choose either once or drain, not both")
    if handlers is not None:
        handlers = validate_handlers(handlers)
    database = Database(settings)
    stop = stop_event if stop_event is not None else asyncio.Event()
    busy: set[int] = set()
    loops = [
        asyncio.create_task(
            _drain_loop(database, settings, stop, handlers=handlers, busy=busy, slot=slot)
            if drain
            else _worker_loop(database, settings, stop, once=once, handlers=handlers)
        )
        for slot in range(1 if once else settings.worker_concurrency)
    ]
    stopped = asyncio.create_task(stop.wait())
    try:
        # Draining loops end one by one, and a finished one must not stop the others.
        active = set(loops)
        while active and not stopped.done():
            completed, _ = await asyncio.wait(
                [*active, stopped], return_when=asyncio.FIRST_COMPLETED
            )
            # A failed loop is observed immediately rather than hidden behind healthy loops.
            for task in loops:
                if task in completed:
                    task.result()
                    active.discard(task)
        stop.set()
        _, pending = await asyncio.wait(loops, timeout=settings.worker_shutdown_timeout_seconds)
        for task in pending:
            task.cancel()
        results = await asyncio.gather(*loops, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                raise result
    finally:
        stop.set()
        for task in loops:
            if not task.done():
                task.cancel()
        stopped.cancel()
        await asyncio.gather(*loops, stopped, return_exceptions=True)
        await database.dispose()


async def _run_cli(
    settings: Settings, *, once: bool, drain: bool, handlers: Mapping[str, Handler] | None
) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    previous_handlers = {
        signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGTERM)
    }
    loop_handlers: set[signal.Signals] = set()

    def request_stop() -> None:
        if stop.is_set() and main_task is not None:
            main_task.cancel()
        else:
            stop.set()

    def portable_signal(signum: int, frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(request_stop)

    try:
        for signum in previous_handlers:
            try:
                loop.add_signal_handler(signum, request_stop)
                loop_handlers.add(signum)
            except NotImplementedError:
                signal.signal(signum, portable_signal)
        await run_worker(
            settings, handlers=handlers, once=once, drain=drain, stop_event=stop
        )
    finally:
        for signum, previous in previous_handlers.items():
            if signum in loop_handlers:
                loop.remove_signal_handler(signum)
            signal.signal(signum, previous if previous is not None else signal.SIG_DFL)


def main(handlers: Mapping[str, Handler] | None = None) -> None:
    """Run the worker command. Another project calls this with its own job types."""
    parser = argparse.ArgumentParser(description="Execute locally persisted jobs.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="Process at most one job and exit.")
    mode.add_argument(
        "--drain",
        action="store_true",
        help="Work until no job is due, then exit. Retries that lie in the future are left.",
    )
    arguments = parser.parse_args()
    with asyncio.Runner(loop_factory=create_event_loop) as runner:
        try:
            runner.run(
                _run_cli(
                    Settings(), once=arguments.once, drain=arguments.drain, handlers=handlers
                )
            )
        except (KeyboardInterrupt, asyncio.CancelledError):
            return


if __name__ == "__main__":
    main()

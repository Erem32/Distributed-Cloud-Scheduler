"""Draining: do everything that is due, wait for nothing else, and then stop."""

import asyncio
import re
import subprocess
import sys
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from uuid import UUID

import pytest
import pytest_asyncio
from pydantic import JsonValue
from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError

from distributed_cloud_scheduler import worker
from distributed_cloud_scheduler.config import Settings
from distributed_cloud_scheduler.database import Database
from distributed_cloud_scheduler.execution import claim_pending
from distributed_cloud_scheduler.execution import has_due_work as code_has_due_work
from distributed_cloud_scheduler.jobs import Job, JobCreate, JobStatus, create_job
from distributed_cloud_scheduler.tasks import Handler, TaskError

# Far more than a drain needs, and far less than the 60 s of a retry in the future.
LIMIT_SECONDS = 15


@pytest.fixture
def settings(migrated_integration_database_url: str) -> Settings:
    return Settings(
        database_url=migrated_integration_database_url,
        worker_poll_interval_seconds=0.05,
        execution_retry_base_seconds=60,
        execution_retry_max_seconds=60,
        _env_file=None,
    )


@pytest_asyncio.fixture
async def database(settings: Settings) -> AsyncIterator[Database]:
    database = Database(settings)
    try:
        yield database
    finally:
        await database.dispose()


async def has_due_work(database: Database) -> bool:
    """The SQL in the README starts workers elsewhere, so it must agree with the code."""
    readme = (Path(__file__).resolve().parents[2] / "README.md").read_text(encoding="utf-8")
    question = re.search(r"```sql\n(.+?)\n```", readme, re.DOTALL)
    assert question is not None
    async with database.session_factory() as session:
        count = await session.scalar(text(question[1].rstrip(";")))
    due = await code_has_due_work(database)
    assert due is (count > 0)
    return due


async def submit(
    database: Database, job_type: str, payload: dict[str, JsonValue] | None = None, **fields: int
) -> UUID:
    async with database.session_factory() as session:
        job = await create_job(session, JobCreate(type=job_type, payload=payload or {}, **fields))
        return job.id


async def read(database: Database, job_id: UUID) -> Job:
    async with database.session_factory() as session:
        job = await session.get(Job, job_id)
        assert job is not None
        return job


async def execute(database: Database, statement: str, job_id: UUID) -> None:
    async with database.session_factory.begin() as session:
        await session.execute(text(statement), {"id": job_id})


async def drain(settings: Settings, handlers: Mapping[str, Handler] | None = None) -> None:
    async with asyncio.timeout(LIMIT_SECONDS):
        await worker.run_worker(settings, handlers=handlers, drain=True)


@pytest.mark.asyncio
async def test_empty_database_stops_at_once(settings: Settings, database: Database) -> None:
    assert await has_due_work(database) is False
    await drain(settings)


@pytest.mark.asyncio
@pytest.mark.parametrize("concurrency", [1, 3])
async def test_all_new_jobs_run_including_one_saved_meanwhile(
    settings: Settings, database: Database, concurrency: int
) -> None:
    added: list[UUID] = []

    async def own_job(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        if payload.get("add"):
            added.append(await submit(database, "own_job"))
        return {"attempt": attempt}

    job_ids = [await submit(database, "own_job", {"add": index == 4}) for index in range(5)]
    await drain(
        settings.model_copy(update={"worker_concurrency": concurrency}), {"own_job": own_job}
    )
    assert len(added) == 1
    for job_id in (*job_ids, *added):
        job = await read(database, job_id)
        assert (job.status, job.result_metadata) == (JobStatus.SUCCEEDED, {"attempt": 1})


@pytest.mark.asyncio
async def test_own_handlers_replace_the_built_in_ones(
    settings: Settings, database: Database
) -> None:
    async def own_job(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        return {}

    built_in = await submit(database, "calculation", {"numbers": [1]})
    await drain(settings, {"own_job": own_job})
    job = await read(database, built_in)
    assert job.status is JobStatus.FAILED
    assert job.error_info == {"code": "unknown_task", "retryable": False}


@pytest.mark.asyncio
async def test_future_retry_is_left_and_a_due_one_is_run(
    settings: Settings, database: Database
) -> None:
    job_id = await submit(database, "controlled_failure", {"fail_until_attempt": 1})
    await drain(settings)
    waiting = await read(database, job_id)
    assert (waiting.status, waiting.attempt_count) == (JobStatus.RETRY_WAIT, 1)
    assert await has_due_work(database) is False

    await execute(
        database, "UPDATE jobs SET next_attempt_at = clock_timestamp() WHERE id = :id", job_id
    )
    assert await has_due_work(database) is True
    await drain(settings)
    assert (await read(database, job_id)).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_job_of_a_dead_worker_is_due_once_its_lease_has_ended(
    settings: Settings, database: Database
) -> None:
    job_id = await submit(database, "calculation", {"numbers": [1]})
    assert await claim_pending(database, lease_seconds=60) is not None
    # Its worker may still be alive, so nobody else may touch it and draining doesn't wait.
    assert await has_due_work(database) is False
    await drain(settings)
    assert (await read(database, job_id)).status is JobStatus.RUNNING

    await execute(
        database,
        "UPDATE jobs SET started_at = clock_timestamp() - interval '2 seconds', "
        "lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = :id",
        job_id,
    )
    assert await has_due_work(database) is True
    await drain(settings)
    job = await read(database, job_id)
    # The lost attempt is recorded and gets the ordinary pause before its retry.
    assert job.status is JobStatus.RETRY_WAIT
    assert job.error_info == {"code": "worker_lost", "retryable": True}
    assert await has_due_work(database) is False


@pytest.mark.asyncio
async def test_more_dead_jobs_than_one_recovery_batch_are_all_recovered(
    settings: Settings, database: Database
) -> None:
    async with database.session_factory.begin() as session:
        await session.execute(
            text(
                "INSERT INTO jobs (id, type, payload, status, attempt_count, claim_token, "
                "started_at, lease_expires_at) SELECT gen_random_uuid(), 'calculation', '{}', "
                "'RUNNING', 1, gen_random_uuid(), clock_timestamp() - interval '2 seconds', "
                "clock_timestamp() - interval '1 second' FROM generate_series(1, 150)"
            )
        )
        await session.execute(
            text(
                "INSERT INTO job_attempts (job_id, attempt_number, claim_token, started_at) "
                "SELECT id, 1, claim_token, started_at FROM jobs"
            )
        )
    await drain(settings)
    async with database.session_factory() as session:
        assert set(await session.scalars(select(Job.status))) == {JobStatus.RETRY_WAIT}


@pytest.mark.asyncio
async def test_due_job_locked_by_someone_else_is_waited_for(
    settings: Settings, database: Database
) -> None:
    job_id = await submit(database, "calculation", {"numbers": [1, 2]})
    async with database.session_factory.begin() as session:
        await session.execute(
            text("SELECT id FROM jobs WHERE id = :id FOR UPDATE"), {"id": job_id}
        )
        draining = asyncio.create_task(drain(settings))
        await asyncio.sleep(0.4)
        assert not draining.done()
    await draining
    assert (await read(database, job_id)).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_running_job_is_finished_even_after_the_shutdown_limit(
    settings: Settings, database: Database
) -> None:
    """The other loops find nothing to do. That must not cut off the one that works."""

    async def slow(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        await asyncio.sleep(0.6)
        return {"finished": True}

    job_id = await submit(database, "slow")
    await drain(
        settings.model_copy(
            update={"worker_concurrency": 3, "worker_shutdown_timeout_seconds": 0.05}
        ),
        {"slow": slow},
    )
    job = await read(database, job_id)
    assert (job.status, job.result_metadata) == (JobStatus.SUCCEEDED, {"finished": True})


@pytest.mark.asyncio
async def test_idle_loop_helps_while_another_one_is_still_working(
    settings: Settings, database: Database
) -> None:
    quick_done = asyncio.Event()

    async def slow(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        await asyncio.sleep(0.3)
        await submit(database, "quick")
        # Only another loop can run the quick job, because this one waits for it.
        await quick_done.wait()
        return {}

    async def quick(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        quick_done.set()
        return {}

    job_id = await submit(database, "slow")
    await drain(
        settings.model_copy(update={"worker_concurrency": 2}), {"slow": slow, "quick": quick}
    )
    assert (await read(database, job_id)).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_job_picked_up_while_another_loop_decides_to_stop_is_finished(
    settings: Settings, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    saved, started = asyncio.Event(), asyncio.Event()
    job_ids: list[UUID] = []

    async def slow(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        started.set()
        await asyncio.sleep(0.6)
        return {}

    async def outdated_answer(database: Database) -> bool:
        """The first loop hears "nothing is due" just before a new job is picked up."""
        if not job_ids:
            job_ids.append(await submit(database, "slow"))
            saved.set()
            await started.wait()
            return False
        await saved.wait()
        return await code_has_due_work(database)

    monkeypatch.setattr(worker, "has_due_work", outdated_answer)
    await drain(
        settings.model_copy(
            update={"worker_concurrency": 2, "worker_shutdown_timeout_seconds": 0.05}
        ),
        {"slow": slow},
    )
    assert (await read(database, job_ids[0])).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_connection_problem_ends_an_idle_drain_with_an_error(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unavailable(*args: object, **kwargs: object) -> bool:
        raise OperationalError("SELECT", {}, Exception("dummy"))

    monkeypatch.setattr(worker, "run_once", unavailable)
    with pytest.raises(OperationalError):
        await drain(settings)


@pytest.mark.asyncio
async def test_connection_problem_does_not_cancel_another_loops_job(
    settings: Settings, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_run_once = worker.run_once
    calls = 0

    async def fails_second_time(*args: object, **kwargs: object) -> bool:
        nonlocal calls
        calls += 1
        if calls == 2:
            # Let the first loop start its job before this one fails.
            await asyncio.sleep(0.2)
            raise OperationalError("SELECT", {}, Exception("dummy"))
        return await real_run_once(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(worker, "run_once", fails_second_time)
    job_id = await submit(database, "sleep", {"seconds": 0.5})
    await drain(settings.model_copy(update={"worker_concurrency": 2}))
    assert (await read(database, job_id)).status is JobStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_broken_own_handlers_fail_their_job_but_not_the_worker(
    settings: Settings, database: Database
) -> None:
    async def huge(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        return {"report": "x" * 70_000}

    async def cancelled(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        raise asyncio.CancelledError

    async def gone(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        raise TaskError("commit_not_found", retryable=False)

    async def fine(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
        return {}

    handlers: dict[str, Handler] = {
        "huge": huge, "cancelled": cancelled, "gone": gone, "fine": fine
    }
    jobs = {name: await submit(database, name) for name in handlers}
    await drain(settings, handlers)
    outcomes = {}
    for name, job_id in jobs.items():
        job = await read(database, job_id)
        outcomes[name] = (job.status.value, job.error_info and job.error_info["code"])
    assert outcomes == {
        "huge": ("FAILED", "invalid_result"),
        "cancelled": ("RETRY_WAIT", "internal_error"),
        "gone": ("FAILED", "commit_not_found"),
        "fine": ("SUCCEEDED", None),
    }


@pytest.mark.asyncio
async def test_drain_command_exits_with_zero(settings: Settings, database: Database) -> None:
    job_id = await submit(database, "calculation", {"numbers": [1, 2]})
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-m", "distributed_cloud_scheduler.worker", "--drain"],
        capture_output=True,
        text=True,
        timeout=LIMIT_SECONDS,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert (await read(database, job_id)).result_metadata == {"sum": 3}


@pytest.mark.asyncio
async def test_once_and_drain_exclude_each_other(settings: Settings) -> None:
    with pytest.raises(ValueError, match="either once or drain"):
        await worker.run_worker(settings, once=True, drain=True)

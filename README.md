# Distributed Cloud Scheduler

[![CI](https://github.com/Erem32/Distributed-Cloud-Scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Erem32/Distributed-Cloud-Scheduler/actions/workflows/ci.yml)

**A crash-safe distributed job queue built on PostgreSQL. Kill a worker in the middle of
a job, and another one finishes it, with exactly one result saved.**

It is the job engine behind [Workflow Fixer](https://github.com/Erem32/workflow-fixer), my
AI-powered bot on Azure that repairs security holes in GitHub Actions workflows. It also runs
on its own, with one PostgreSQL database and no separate message broker.

| Tested | Result |
| --- | --- |
| 10 random `SIGKILL`s across 8 workers, 200 jobs | **200 of 200 finished**, each with one saved result |
| 10% of first attempts fail on purpose, 900 jobs | **900 of 900 finished**; only 810 without retries |
| 7,200 benchmark jobs | **All succeeded on the first attempt**, up to 71 jobs/s with one worker on one CPU core |
| 1,172 automated tests | All pass, 378 of them against a real PostgreSQL 17 |

What it does: concurrent workers, scheduled jobs, retries with backoff and jitter,
idempotent submission, priorities with aging, dead letters, manual recovery, a full history of
every attempt, structured logs and Prometheus metrics.

**Stack:** Python 3.12+, FastAPI, Pydantic, SQLAlchemy 2, psycopg, PostgreSQL 17,
Alembic, asyncio, Docker, pytest, Ruff and strict mypy.

## Architecture

```mermaid
flowchart LR
    Client[Your app or Swagger] --> API[API]
    API -->|save a job| DB[(PostgreSQL)]
    Scheduler[Scheduler] -->|release jobs<br/>that are due| DB
    DB -->|claim a job| Worker[Workers]
    Worker -->|save the result| DB
    Worker --> Tasks[Your job handlers]
```

PostgreSQL is the queue. An optional dispatcher can also send jobs through
[Google Pub/Sub](#optional-local-pubsub-path), with the same ownership rules.

### When a worker dies

```mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as PostgreSQL
    participant B as Worker B
    A->>DB: claim the job (token 1, 60 s lease)
    Note over A: killed or frozen
    Note over DB: the lease ends
    B->>DB: record attempt 1 as worker_lost
    B->>DB: claim the job (token 2)
    B->>DB: save the result
    A--xDB: a late result with token 1 is refused
```

| Problem | How it is solved |
| --- | --- |
| Two workers want the same job | Row locks with `FOR UPDATE SKIP LOCKED` in short transactions give each worker a different job. |
| A worker dies | Its lease ends, the lost attempt is recorded, and the job is tried again. |
| A slow worker comes back too late | Every claim has its own fencing token, and a result with an old token is refused. |
| A client sends the same job twice | With the same `Idempotency-Key` it gets the first job back; other content is refused. |
| A job keeps failing | Retries wait longer each time, with jitter. When the attempts run out, the job is `DEAD_LETTERED`; an error that can't be fixed by repeating is `FAILED` at once. |
| A failed job must run again | It is reopened as a new generation, and its old attempts stay in the history. |
| A job is saved, but its message is lost | The job and its outbox entry are saved in one transaction, so the dispatcher can always send it again. |

Handlers run outside database transactions, so a slow job never holds a lock. A handler can
run again after a crash, so one that calls another system should be safe to repeat.

## Quick start

You need Docker with Compose. This builds the image, creates the tables and starts the
API, a worker and the scheduler:

```bash
git clone https://github.com/Erem32/Distributed-Cloud-Scheduler.git
cd Distributed-Cloud-Scheduler
cp .env.example .env
docker compose run --rm --build api python -m alembic upgrade head
docker compose --profile demo up -d --wait
```

Open **[Swagger UI](http://127.0.0.1:8000/docs)**, or send a job from the terminal:

```bash
curl -X POST http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"type":"calculation","payload":{"numbers":[1,2,3]}}'
curl 'http://127.0.0.1:8000/jobs?limit=1'
```

The second command shows the job as `SUCCEEDED` with `"result_metadata":{"sum":6}`.

The ports are only open on your own computer: 8000 for the API and 5433 for PostgreSQL.
Change them in `.env` with `API_PORT` and `POSTGRES_PORT`. If you change the PostgreSQL port
or password, change the three database URLs there too.

`docker compose --profile demo down` stops everything and keeps the data. Add `--volumes`
to erase it.

### Kill a worker yourself

Start a 10-second job, kill its worker while it runs, and start a new one:

```bash
curl -X POST http://127.0.0.1:8000/jobs -H 'Content-Type: application/json' \
  -d '{"type":"sleep","payload":{"seconds":10}}'
sleep 3
docker compose kill -s SIGKILL worker
docker compose --profile demo up -d worker
```

After about 75 seconds the job is `SUCCEEDED`, and `GET /jobs/{job_id}/attempts` shows both
attempts: the first `FAILED` with `worker_lost`, the second `SUCCEEDED`.

<details>
<summary>The larger test: 8 workers, 200 jobs, 10 kills</summary>

```bash
docker compose --profile demo up -d --wait --scale worker=8 worker
seq 200 | xargs -P10 -I{} curl -s -o /dev/null -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"sleep","payload":{"seconds":3},"max_attempts":10}'
for i in $(seq 10); do
  sleep 5
  docker kill -s KILL "$(docker compose ps -q worker | shuf -n1)"
  docker compose --profile demo up -d --scale worker=8 worker
done
```

Wait two minutes, then count the attempts:

```bash
docker compose exec db psql -U scheduler -c \
  "SELECT status, error_info->>'code' AS code, count(*) FROM job_attempts
   WHERE job_id IN (SELECT id FROM jobs WHERE max_attempts = 10) GROUP BY 1, 2"
```

On 2026-12-22 this gave 200 `SUCCEEDED` attempts for 200 jobs, and 10 `worker_lost` attempts
for the 10 kills. No job needed more than two attempts.

</details>

## API walkthrough

| Endpoint | Behavior |
| --- | --- |
| `POST /jobs` | `201` creates; matching submission-key replay returns `200`; conflicting content returns `409`. |
| `GET /jobs/{job_id}` | Current persisted job, result/error and lifecycle timestamps. |
| `GET /jobs` | Newest-first listing; `limit` 1–100, `offset` 0–10,000. |
| `GET /jobs/{job_id}/attempts` | Paginated history, optionally filtered by generation. |
| `POST /jobs/{job_id}/retry` | `202` reopens an eligible failed/dead-lettered generation; stale/ineligible requests return `409`. |
| `GET /health`, `GET /ready` | Process liveness and bounded PostgreSQL readiness. |
| `GET /metrics` | Process-local Prometheus exposition, outside Swagger. |

**Submission identity.** Supply a fresh `Idempotency-Key` in Swagger or as an
HTTP header, then repeat the same request: it returns the same job's current
state. Changing payload, type, attempt budget, original schedule or priority
under that key conflicts. Keys are case-sensitive, global within the database
and retained while jobs exist. No key creates a separate job for every request.

**Controlled retries.** Submit the following, then inspect attempt history:

```json
{"type":"controlled_failure","payload":{"fail_until_attempt":1},"max_attempts":3}
```

Attempt 1 records a retryable failure and its due time; attempt 2 succeeds with
`{"attempt": 2}`. Using `max_attempts: 1` produces one failed attempt and an
application dead letter with `attempts_exhausted` context. Manual recovery takes
`{"expected_generation": 0}` for a `FAILED` or `DEAD_LETTERED` generation-zero
job, opens generation 1 and preserves history. It keeps the payload and budget:
reopening that one-attempt workload fails again on its first attempt.

**Scheduling and priority.** Set `scheduled_at` to a future time with an offset, such as
`2030-01-01T09:00:00+01:00`; the job stays `SCHEDULED` until the scheduler admits it.

Dates require an offset and at most six fractional digits. Past dates are allowed
and still require admission. PostgreSQL's clock governs eligibility; polling,
locks and capacity can delay execution after due.

Priority is immutable, from 0 to 9, default 0. Each level gives eligible database
candidates a five-second preference, capped at 45 seconds; older eligibility ages
ahead of fresh urgent work. Retries and manual recovery begin new eligibility
episodes. This policy does not promise preemption or global execution ordering.

Other built-in handlers are `sleep` (`{"seconds": 0.05}`, at most 10 seconds) and
`calculation` (up to 1,000 finite numbers within ±1 billion). The API validates
bounded generic JSON; handler-specific validation occurs during execution.
Unknown types and invalid handler inputs become permanent failures.

Runtime settings live in [config.py](src/distributed_cloud_scheduler/config.py).
The worker defaults to concurrency 1, a 0.5-second idle poll, a 15-second task
timeout and a 60-second lease. A job may take up to 240 seconds
(`WORKER_TASK_TIMEOUT_SECONDS`). The lease is set once, when the job is claimed,
and isn't renewed, so `WORKER_LEASE_SECONDS` (at most 300) must be more than
5 seconds longer. Other combinations are refused at the start. Host commands read
`.env`; Compose passes the internal database URL. Supply other container overrides explicitly, for example:

```bash
docker compose run --rm -e WORKER_CONCURRENCY=5 api python -m distributed_cloud_scheduler.worker
```

## Use it in another project

Install it at one exact commit. Without an extra, Google's Pub/Sub package isn't installed:

```text
distributed-cloud-scheduler @ git+https://github.com/Erem32/Distributed-Cloud-Scheduler@<full commit>
distributed-cloud-scheduler[pubsub] @ git+...   # only for the dispatcher and Pub/Sub
```

**1. Set up the database.** The migrations are part of the package. This command reads
`DATABASE_URL`, works in any folder and changes nothing when it is repeated:

```bash
python -m distributed_cloud_scheduler.migrate
```

From Python, the same is `migrate(settings)` in `distributed_cloud_scheduler.migrate`.

**2. Add your own job types.** A handler is an async function. It gets the payload and the
attempt number, and returns the result as a JSON object of at most 64 KiB:

```python
# my_worker.py
from pydantic import JsonValue

from distributed_cloud_scheduler.tasks import TaskError
from distributed_cloud_scheduler.worker import main


async def send_report(payload: dict[str, JsonValue], attempt: int) -> dict[str, JsonValue]:
    if payload.get("to") is None:
        raise TaskError("no_receiver", retryable=False)  # repeating it can't help
    return {"sent_to": payload["to"]}


if __name__ == "__main__":
    main({"send_report": send_report})
```

`python my_worker.py` works until it is stopped, `--once` runs at most one job, and
`--drain` stops when nothing is due. Inside a running event loop, use
`await run_worker(settings, handlers={...}, drain=True)` instead.

- Your job types **replace** the built-in ones. To keep those too, pass
  `{**BUILT_IN_HANDLERS, "send_report": send_report}`.
- `TaskError(code, retryable=...)` decides whether the job is tried again. Any other
  exception and a timeout count as retryable. Only the code is saved, never the message.
- Any well-formed job type can be saved. If the worker has no handler for it, the job
  fails permanently with `unknown_task`. So start a worker that knows a new job type
  before saving the first job, and never run workers with different job types on one database.
- The time limit can only interrupt a handler at an `await`. Run blocking code with
  `asyncio.to_thread`; a thread that has started isn't stopped by the limit.

**3. Save a job.** With a key, a repeated request changes nothing and returns the first job:

```python
database = Database(settings)  # from .database, once per application; end with .dispose()

async with database.session_factory() as session:
    saved = await create_or_replay_job(  # from .jobs, like JobCreate
        session,
        JobCreate(type="send_report", payload={"to": "ada"}),
        idempotency_key="report:ada:2030-01-01",
    )
print(saved.job.id, saved.created)  # created is False for a repeated request
```

A key has 1-128 letters, digits or `._:-`, so no `/`. The same key with other content
raises `IdempotencyConflict`. On Windows, psycopg needs the event loop from
`distributed_cloud_scheduler.__main__.create_event_loop`.

### What `--drain` counts as due

| Job | Due? |
| --- | --- |
| New (`PENDING`, `QUEUED`) | Yes |
| Waiting for a retry (`RETRY_WAIT`) | Once its time has come. The worker doesn't wait for it |
| `RUNNING`, but its worker died | Once its lease has ended. The lost attempt is recorded and the job gets its normal retry time, which is usually in the future, so a later start finishes it |
| `RUNNING` in another worker | No |
| `SCHEDULED` | No. The scheduler process turns it into a new job first |

The worker finishes its own running jobs, checks once more and then exits with code 0,
also when jobs failed: their outcome is in the database. It exits with an error when
the database can't be reached. A platform that starts the worker on demand can use this
question; anything above 0 means "start":

```sql
SELECT count(*) FROM jobs
WHERE status IN ('PENDING', 'QUEUED')
   OR (status = 'RETRY_WAIT' AND next_attempt_at <= clock_timestamp())
   OR (status = 'RUNNING' AND lease_expires_at <= clock_timestamp());
```

## Verification

The [CI workflow](.github/workflows/ci.yml) runs Ruff, strict mypy and all **1,172 tests**
on every push to `main`, with a real PostgreSQL 17 on Python 3.12. The tests cover
migrations, concurrent claims, cancellation, retries, ownership and crash recovery,
including killed worker processes.

To run the same checks on your computer, you need Python 3.12+ and the database from the
quick start:

```bash
python3 -m venv .venv
source .venv/bin/activate    # Windows: .venv\Scripts\activate
python -m pip install -e ".[dev]"
docker compose exec db createdb -U scheduler scheduler_test
python scripts/check.py
```

The test database's name must end in `_test`; it is set with `TEST_DATABASE_URL` in `.env`.
Without it, the integration tests are skipped.

## Performance measurements

One worker with one CPU core finished **71 jobs per second** that each wait 50 ms, 4.9 times as
many as with one job at a time. All **7,200 measured jobs succeeded** with one attempt each.

Each row is the median of three runs of 300 jobs. Calculation adds up 1,000 numbers, and sleep
waits 50 ms. Latency is the time from saving a job to its result; because all 300 jobs
arrive in one burst, most of it is time spent in the queue.

| Workload | Jobs at once | Jobs/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Calculation | 1 | 43.54 | 2341.04 | 4136.86 | 4253.30 |
| Calculation | 5 | 67.05 | 1151.54 | 1714.43 | 1772.36 |
| Calculation | 10 | 67.55 | 1286.23 | 1974.12 | 2060.40 |
| Calculation | 20 | 66.19 | 1196.52 | 2039.22 | 2097.38 |
| Sleep 50 ms | 1 | 14.38 | 9535.51 | 18152.13 | 18932.12 |
| Sleep 50 ms | 5 | 54.04 | 1959.55 | 3395.23 | 3507.96 |
| Sleep 50 ms | 10 | 70.91 | 1276.74 | 2118.23 | 2176.17 |
| Sleep 50 ms | 20 | 69.23 | 1466.40 | 2326.73 | 2468.22 |

More than 10 jobs at once added nothing: the worker came close to the limit of its one core.

<details>
<summary>Method, hardware and raw data</summary>

Windows 11, Intel i5-14600KF (14 cores, 20 threads), 31.72 GiB RAM, Docker Desktop with WSL2.
The database had 2 CPUs and 512 MiB, the API and the worker 1 CPU and 256 MiB each, without
swap. Ten clients sent the jobs over HTTP, and the worker polled every 0.05 seconds. Each run
started with 20 warmup jobs that aren't counted.

Throughput is successful jobs divided by the time from the first submission to the last result.
Each run's percentiles use the nearest-rank method over its 300 jobs. These are short bursts on
one computer, not a sustained load.

The [suite summary](docs/benchmarks/raw/2026-10-09/suite.json) and the
[raw runs](docs/benchmarks/raw/2026-10-09) hold every timing, the package versions and the
resource samples. To repeat it with a new output folder:

```bash
python scripts/local_benchmark.py --output benchmark-results/local-01
```

</details>

## Controlled recovery measurements

Exactly 10% of the first attempts were made to fail. With a budget of three attempts,
**all 900 jobs still succeeded**. The same jobs with a budget of one show what the retries saved.

| Cohort, three runs | First-attempt successes | Final successes | Dead letters | Attempts/outboxes | Automatic retries |
| --- | ---: | ---: | ---: | ---: | ---: |
| Recovery, budget 3 | 810/900 | 900/900 | 0 | 990 | 90 |
| Exhaustion control, budget 1 | 810/900 | 810/900 | 90 | 900 | 0 |

From the first failure to the final success took 1.0 seconds at the median and 1.7 at p95, with
the backoff limited to 1 second.

<details>
<summary>Method and raw data</summary>

Three pairs of runs with 300 jobs each and the seeds 20261010 to 20261012, five jobs at
once, ten clients and no warmup. All 1,800 jobs and 1,890 attempts were accounted for.
Percentiles are the median of the three runs. This experiment covers handlers that fail;
[the kill test](#kill-a-worker-yourself) covers workers that die.

The [suite summary](docs/reliability/raw/2026-10-10/suite.json) and the
[raw runs](docs/reliability/raw/2026-10-10) hold every outcome, due time and attempt. To repeat it
with a new output folder:

```bash
python scripts/local_reliability.py --output reliability-results/local-01
```

</details>

## Optional local Pub/Sub path

The [emulator Compose file](compose.pubsub.yaml) and
[SDK/push smoke](scripts/pubsub_smoke.py) exercise dispatch, duplicate delivery,
retries, recovery, scheduling and priority without cloud credentials.
It needs the extra `[pubsub]`, which `[dev]` and the Docker image include.
With the test database from [Verification](#verification):

```bash
docker compose -f compose.yaml -f compose.pubsub.yaml up -d --wait db pubsub
export PUBSUB_EMULATOR_HOST=127.0.0.1:8681
python scripts/pubsub_smoke.py --push-host host.docker.internal
docker compose -f compose.yaml -f compose.pubsub.yaml stop pubsub
```

The smoke owns temporary emulator resources and a disposable database schema.
Its push hostname must be reachable from the emulator. Only the emulator was tested, not
Pub/Sub in Google Cloud.

## Source map

- [Application package](src/distributed_cloud_scheduler): API, domain, execution,
  scheduler, outbox, transport and observability.
- [Migrations](src/distributed_cloud_scheduler/migrations): explicit schema evolution and guarded compatibility.
- [Tests](tests): unit and PostgreSQL integration evidence.
- [Scripts](scripts): local verification, SDK smoke and bounded experiments.
- [Compose](compose.yaml) and [Dockerfile](Dockerfile): the local runtime.

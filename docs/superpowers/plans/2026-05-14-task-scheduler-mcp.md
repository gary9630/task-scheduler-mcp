# Task Scheduler MCP Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a PostgreSQL-backed MCP stdio server that schedules one-off, recurring, and dependency-linked tasks with tools, resources, prompts, watcher, queue, worker, and demo execution.

**Architecture:** Use a thin low-level MCP `Server` with lifespan-managed app state. Keep MCP transport separate from scheduler services and PostgreSQL repositories. Use PostgreSQL as durable state, `asyncio.Queue[int]` as first-version in-process buffering, and a safe demo executor that never executes task descriptions.

**Tech Stack:** Python 3.11+, official `mcp` Python SDK, `asyncpg`, PostgreSQL 16, `python-dateutil`, `croniter`, `pytest`, `pytest-asyncio`.

---

## Reference Notes

Current MCP Python SDK docs support both FastMCP and low-level `Server` APIs. Use the low-level `Server` here because it lets `list_tools` return the exact JSON schemas from the dictionary registry. Implement `app.mcp_server` with `mcp.server.lowlevel.Server`, `mcp.server.stdio.stdio_server()`, lifespan context, and `server.run(read_stream, write_stream, initialization_options)` so `python -m app.mcp_server` behaves as a stdio server.

## File Structure

Create this structure:

```text
app/
  __init__.py
  config.py
  db.py
  errors.py
  events.py
  executor.py
  mcp_server.py
  models.py
  prompts.py
  queueing.py
  registry.py
  repository.py
  resources.py
  schemas.py
  services.py
  time_utils.py
  watcher.py
  worker.py
tests/
  conftest.py
  test_dependencies.py
  test_mcp_contract.py
  test_prompts.py
  test_recurring.py
  test_registry.py
  test_repository.py
  test_resources.py
  test_scheduler_integration.py
  test_time_utils.py
requirements.txt
docker-compose.yml
README.md
```

## Shared Test Commands

Use these commands after the relevant tasks create the files they need:

```bash
python -m compileall app tests
pytest -q
pytest -q tests/test_time_utils.py
pytest -q tests/test_repository.py
pytest -q tests/test_recurring.py
pytest -q tests/test_dependencies.py
pytest -q tests/test_registry.py tests/test_mcp_contract.py
pytest -q tests/test_scheduler_integration.py
```

For PostgreSQL-backed tests:

```bash
docker compose up -d postgres
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
export TEST_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler_test
```

Do not use `rm -rf` or any recursive delete command. If a local database reset is needed, reset with SQL against the test database, not filesystem deletion.

---

### Task 1: Bootstrap Dependencies And Local PostgreSQL

**Files:**
- Create: `app/__init__.py`
- Create: `requirements.txt`
- Create: `docker-compose.yml`
- Modify: `README.md`

- [ ] **Step 1: Create package marker**

Write `app/__init__.py`:

```python
"""Task Scheduler MCP server package."""
```

- [ ] **Step 2: Create Python dependencies**

Write `requirements.txt`:

```text
mcp>=1.12.4
asyncpg>=0.29
croniter>=2.0
python-dateutil>=2.9
pytest>=8.0
pytest-asyncio>=0.23
```

- [ ] **Step 3: Add local PostgreSQL compose service**

Write `docker-compose.yml`:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: scheduler
      POSTGRES_PASSWORD: scheduler
      POSTGRES_DB: scheduler
    ports:
      - "54329:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U scheduler -d scheduler"]
      interval: 2s
      timeout: 5s
      retries: 20
```

- [ ] **Step 4: Update README with bootstrap commands**

Append these sections to `README.md`:

````markdown
## Development Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
docker compose up -d postgres
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
export TEST_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler_test
```

## Run

```bash
python -m app.mcp_server
```

The server uses stdio transport, so it should appear to wait for input.
Logs must go to stderr because stdout is reserved for MCP JSON-RPC.

## Test

```bash
pytest -q
python -m compileall app tests
```
````

- [ ] **Step 5: Verify package import baseline**

Run:

```bash
python -m compileall app
```

Expected: compile succeeds.

- [ ] **Step 6: Commit**

```bash
git add app/__init__.py requirements.txt docker-compose.yml README.md
git commit -m "chore: bootstrap scheduler project"
```

---

### Task 2: Config, Errors, Time Utilities, And Models

**Files:**
- Create: `app/config.py`
- Create: `app/errors.py`
- Create: `app/time_utils.py`
- Create: `app/models.py`
- Test: `tests/test_time_utils.py`

- [ ] **Step 1: Write failing time utility tests**

Write `tests/test_time_utils.py`:

```python
from datetime import timezone

import pytest

from app.time_utils import bucket_start_for, format_utc, parse_datetime_to_utc, utcnow


def test_parse_naive_datetime_as_utc():
    result = parse_datetime_to_utc("2025-01-01T00:00:00")
    assert result.tzinfo == timezone.utc
    assert format_utc(result) == "2025-01-01T00:00:00Z"


def test_parse_offset_datetime_to_utc():
    result = parse_datetime_to_utc("2025-01-01T08:30:00+08:00")
    assert format_utc(result) == "2025-01-01T00:30:00Z"


def test_parse_z_datetime_to_utc():
    result = parse_datetime_to_utc("2025-01-01T00:00:00Z")
    assert format_utc(result) == "2025-01-01T00:00:00Z"


def test_invalid_datetime_raises_value_error():
    with pytest.raises(ValueError, match="Invalid ISO-8601 datetime"):
        parse_datetime_to_utc("not-a-date")


def test_bucket_start_truncates_to_utc_hour():
    dt = parse_datetime_to_utc("2026-05-14T09:37:12+08:00")
    assert format_utc(bucket_start_for(dt)) == "2026-05-14T01:00:00Z"


def test_utcnow_is_timezone_aware():
    assert utcnow().tzinfo == timezone.utc
```

- [ ] **Step 2: Run failing tests**

Run:

```bash
pytest -q tests/test_time_utils.py
```

Expected: import failure because `app.time_utils` does not exist.

- [ ] **Step 3: Implement config**

Write `app/config.py`:

```python
from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    database_url: str
    watch_interval_seconds: float = 2.0
    watch_batch_size: int = 100
    worker_count: int = 1
    execution_delay_seconds: float = 2.0
    worker_lease_seconds: int = 60
    log_level: str = "INFO"


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _int_env(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def load_settings() -> Settings:
    database_url = os.getenv("SCHEDULER_DATABASE_URL")
    if not database_url:
        raise RuntimeError("SCHEDULER_DATABASE_URL is required")

    return Settings(
        database_url=database_url,
        watch_interval_seconds=_float_env("SCHEDULER_WATCH_INTERVAL_SECONDS", 2.0),
        watch_batch_size=_int_env("SCHEDULER_WATCH_BATCH_SIZE", 100),
        worker_count=_int_env("SCHEDULER_WORKER_COUNT", 1),
        execution_delay_seconds=_float_env("SCHEDULER_EXECUTION_DELAY_SECONDS", 2.0),
        worker_lease_seconds=_int_env("SCHEDULER_WORKER_LEASE_SECONDS", 60),
        log_level=os.getenv("SCHEDULER_LOG_LEVEL", "INFO"),
    )
```

- [ ] **Step 4: Implement errors**

Write `app/errors.py`:

```python
class SchedulerError(Exception):
    """Base exception for scheduler domain errors."""


class ValidationError(SchedulerError):
    """Raised when user input is invalid."""


class NotFoundError(SchedulerError):
    """Raised when an entity cannot be found."""


class ConflictError(SchedulerError):
    """Raised when a requested state change conflicts with current state."""
```

- [ ] **Step 5: Implement time utilities**

Write `app/time_utils.py`:

```python
from datetime import datetime, timezone


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def parse_datetime_to_utc(value: str) -> datetime:
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 datetime: {value}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_utc(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    normalized = dt.astimezone(timezone.utc).replace(microsecond=0)
    return normalized.isoformat().replace("+00:00", "Z")


def bucket_start_for(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    normalized = dt.astimezone(timezone.utc)
    return normalized.replace(minute=0, second=0, microsecond=0)
```

- [ ] **Step 6: Implement models**

Write `app/models.py` with enums and dataclasses:

```python
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any


class JobStatus(StrEnum):
    PENDING = "pending"
    BLOCKED = "blocked"
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class RecurringStatus(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"
    CANCELLED = "cancelled"


class ScheduleType(StrEnum):
    CRON = "cron"
    RRULE = "rrule"


class MisfirePolicy(StrEnum):
    SKIP = "skip"
    LATEST_ONLY = "latest_only"
    CATCH_UP = "catch_up"


class OverlapPolicy(StrEnum):
    ALLOW = "allow"
    SKIP = "skip"
    QUEUE = "queue"


class TriggerStatus(StrEnum):
    COMPLETED = "completed"
    FAILED = "failed"
    ANY = "any"


@dataclass(frozen=True)
class Job:
    id: int
    description: str
    scheduled_at: datetime
    bucket_start: datetime
    status: JobStatus
    attempts: int
    max_attempts: int
    created_at: datetime
    updated_at: datetime
    idempotency_key: str | None = None
    recurring_job_id: int | None = None
    result: str | None = None
    error: str | None = None
    cancel_requested: bool = False
    locked_by: str | None = None
    lease_expires_at: datetime | None = None
    enqueued_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    cancelled_at: datetime | None = None


@dataclass(frozen=True)
class RecurringJob:
    id: int
    description: str
    schedule_type: ScheduleType
    schedule_expr: str
    timezone: str
    next_run_at: datetime
    status: RecurringStatus
    misfire_policy: MisfirePolicy
    overlap_policy: OverlapPolicy
    created_at: datetime
    updated_at: datetime
    last_materialized_at: datetime | None = None


@dataclass(frozen=True)
class JobDependency:
    id: int
    parent_job_id: int
    child_job_id: int
    trigger_status: TriggerStatus
    created_at: datetime


@dataclass(frozen=True)
class JobEvent:
    id: int
    event_type: str
    payload: dict[str, Any]
    created_at: datetime
    job_id: int | None = None
    recurring_job_id: int | None = None
```

- [ ] **Step 7: Run tests**

Run:

```bash
pytest -q tests/test_time_utils.py
python -m compileall app
```

Expected: both pass.

- [ ] **Step 8: Commit**

```bash
git add app/config.py app/errors.py app/time_utils.py app/models.py tests/test_time_utils.py
git commit -m "feat: add scheduler foundation models"
```

---

### Task 3: PostgreSQL Schema, Pool, And Test Fixtures

**Files:**
- Create: `app/db.py`
- Create: `tests/conftest.py`
- Test: `tests/test_repository.py`

- [ ] **Step 1: Write a DB initialization smoke test**

Create the first test in `tests/test_repository.py`:

```python
import pytest


@pytest.mark.asyncio
async def test_db_schema_initializes(db_pool):
    async with db_pool.acquire() as conn:
        result = await conn.fetchval(
            "select exists (select 1 from information_schema.tables where table_name = 'jobs')"
        )
    assert result is True
```

- [ ] **Step 2: Run failing test**

Run:

```bash
pytest -q tests/test_repository.py::test_db_schema_initializes
```

Expected: fixture or module import failure.

- [ ] **Step 3: Implement schema and pool helpers**

Write `app/db.py` with:

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS recurring_jobs (
  id BIGSERIAL PRIMARY KEY,
  description TEXT NOT NULL,
  schedule_type TEXT NOT NULL CHECK (schedule_type IN ('cron', 'rrule')),
  schedule_expr TEXT NOT NULL,
  timezone TEXT NOT NULL,
  next_run_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'cancelled')),
  misfire_policy TEXT NOT NULL CHECK (misfire_policy IN ('skip', 'latest_only', 'catch_up')),
  overlap_policy TEXT NOT NULL CHECK (overlap_policy IN ('allow', 'skip', 'queue')),
  last_materialized_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
  id BIGSERIAL PRIMARY KEY,
  description TEXT NOT NULL,
  scheduled_at TIMESTAMPTZ NOT NULL,
  bucket_start TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'blocked', 'queued', 'running', 'completed', 'failed', 'cancelled')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  idempotency_key TEXT UNIQUE,
  recurring_job_id BIGINT REFERENCES recurring_jobs(id),
  result TEXT,
  error TEXT,
  cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
  locked_by TEXT,
  lease_expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  enqueued_at TIMESTAMPTZ,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  cancelled_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS job_dependencies (
  id BIGSERIAL PRIMARY KEY,
  parent_job_id BIGINT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  child_job_id BIGINT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  trigger_status TEXT NOT NULL CHECK (trigger_status IN ('completed', 'failed', 'any')),
  created_at TIMESTAMPTZ NOT NULL,
  UNIQUE(parent_job_id, child_job_id),
  CHECK (parent_job_id <> child_job_id)
);

CREATE TABLE IF NOT EXISTS job_events (
  id BIGSERIAL PRIMARY KEY,
  job_id BIGINT REFERENCES jobs(id) ON DELETE CASCADE,
  recurring_job_id BIGINT REFERENCES recurring_jobs(id) ON DELETE CASCADE,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL,
  CHECK (job_id IS NOT NULL OR recurring_job_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS jobs_pending_due_idx
ON jobs (scheduled_at, id)
WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS jobs_bucket_status_idx
ON jobs (bucket_start, status, scheduled_at, id);

CREATE INDEX IF NOT EXISTS jobs_status_scheduled_idx
ON jobs (status, scheduled_at, id);

CREATE INDEX IF NOT EXISTS jobs_recurring_occurrence_idx
ON jobs (recurring_job_id, scheduled_at, id);

CREATE INDEX IF NOT EXISTS recurring_jobs_due_idx
ON recurring_jobs (next_run_at, id)
WHERE status = 'active';

CREATE INDEX IF NOT EXISTS job_dependencies_parent_idx
ON job_dependencies (parent_job_id, child_job_id);

CREATE INDEX IF NOT EXISTS job_dependencies_child_idx
ON job_dependencies (child_job_id, parent_job_id);

CREATE INDEX IF NOT EXISTS job_events_job_id_idx
ON job_events (job_id, created_at);

CREATE INDEX IF NOT EXISTS job_events_recurring_job_id_idx
ON job_events (recurring_job_id, created_at);
"""

RESET_SQL = """
TRUNCATE TABLE job_events, job_dependencies, jobs, recurring_jobs RESTART IDENTITY CASCADE;
"""


async def create_pool(database_url: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=5)


async def init_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(SCHEMA_SQL)


async def reset_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        await conn.execute(RESET_SQL)


@asynccontextmanager
async def lifespan_pool(database_url: str) -> AsyncIterator[asyncpg.Pool]:
    pool = await create_pool(database_url)
    try:
        await init_schema(pool)
        yield pool
    finally:
        await pool.close()
```

- [ ] **Step 4: Implement async pytest fixtures**

Write `tests/conftest.py`:

```python
import os

import pytest
import pytest_asyncio

from app.db import create_pool, init_schema, reset_schema


@pytest.fixture(scope="session")
def test_database_url() -> str:
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL tests")
    return url


@pytest_asyncio.fixture
async def db_pool(test_database_url):
    pool = await create_pool(test_database_url)
    await init_schema(pool)
    await reset_schema(pool)
    try:
        yield pool
    finally:
        await reset_schema(pool)
        await pool.close()
```

- [ ] **Step 5: Run DB smoke test**

Run:

```bash
pytest -q tests/test_repository.py::test_db_schema_initializes
```

Expected: pass when `TEST_DATABASE_URL` points at PostgreSQL, skip otherwise.

- [ ] **Step 6: Commit**

```bash
git add app/db.py tests/conftest.py tests/test_repository.py
git commit -m "feat: add postgres schema"
```

---

### Task 4: Job Repository State Transitions

**Files:**
- Create: `app/repository.py`
- Modify: `tests/test_repository.py`

- [ ] **Step 1: Add repository behavior tests**

Extend `tests/test_repository.py` with concrete async tests named:

- `test_create_job_returns_id_1_on_clean_db`
- `test_create_job_with_same_idempotency_key_returns_existing`
- `test_list_jobs_is_id_ascending`
- `test_cancel_pending_job_sets_cancelled`
- `test_cancel_completed_job_does_not_mutate_terminal_state`
- `test_claim_due_jobs_moves_pending_to_queued`
- `test_future_job_is_not_claimed`
- `test_start_job_only_starts_queued_jobs`
- `test_complete_job_marks_running_job_completed`
- `test_fail_or_retry_requeues_until_max_attempts`
- `test_reset_expired_inflight_jobs_on_startup`

Use `parse_datetime_to_utc("2025-01-01T00:00:00Z")` for due jobs and `parse_datetime_to_utc("2099-01-01T00:00:00Z")` for future jobs.

- [ ] **Step 2: Add repository fixture**

Add to `tests/conftest.py`:

```python
@pytest_asyncio.fixture
async def job_repo(db_pool):
    from app.repository import JobRepository

    return JobRepository(db_pool)
```

- [ ] **Step 3: Run failing repository tests**

Run:

```bash
pytest -q tests/test_repository.py
```

Expected: import failure for `app.repository`.

- [ ] **Step 4: Implement row conversion helpers**

In `app/repository.py`, implement `_row_to_job(row) -> Job` and `_row_to_recurring_job(row) -> RecurringJob` using enums from `app.models`.

- [ ] **Step 5: Implement `JobRepository` methods**

Implement `JobRepository` with these exact async methods:

- `create_job(self, description, scheduled_at, idempotency_key=None, recurring_job_id=None, status=JobStatus.PENDING, max_attempts=3) -> Job`
- `list_jobs(self, status=None, limit=50, offset=0, recurring_job_id=None) -> list[Job]`
- `get_job(self, job_id: int) -> Job | None`
- `cancel_job(self, job_id: int, reason: str | None = None) -> Job`
- `claim_due_jobs(self, now, limit=100) -> list[Job]`
- `start_job(self, job_id: int, worker_id: str, lease_seconds: int) -> Job | None`
- `complete_job(self, job_id: int, result: str) -> Job`
- `fail_or_retry_job(self, job_id: int, error: str) -> Job`
- `reset_inflight_jobs_on_startup(self) -> int`

Use these transition rules:

- `create_job` trims and validates non-empty description length <= 2000.
- `create_job` returns an existing row if `idempotency_key` already exists.
- `claim_due_jobs` uses `FOR UPDATE SKIP LOCKED` and `RETURNING *`.
- `start_job` updates only rows where `status = 'queued'`.
- `complete_job` updates only rows where `status = 'running'`.
- `fail_or_retry_job` sets `pending` when `attempts + 1 < max_attempts`, else `failed`.
- `cancel_job` directly cancels `pending`, `blocked`, and `queued`; sets `cancel_requested = true` on `running`; returns terminal jobs unchanged.

Core claim SQL:

```sql
WITH due AS (
  SELECT id
  FROM jobs
  WHERE status = 'pending'
    AND scheduled_at <= $1
  ORDER BY scheduled_at ASC, id ASC
  LIMIT $2
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs
SET status = 'queued',
    enqueued_at = $1,
    updated_at = $1
WHERE id IN (SELECT id FROM due)
RETURNING *;
```

- [ ] **Step 6: Run repository tests**

Run:

```bash
pytest -q tests/test_repository.py
```

Expected: all repository tests pass.

- [ ] **Step 7: Commit**

```bash
git add app/repository.py tests/conftest.py tests/test_repository.py
git commit -m "feat: add job repository transitions"
```

---

### Task 5: Recurring Jobs

**Files:**
- Modify: `app/repository.py`
- Create: `app/services.py`
- Create: `tests/test_recurring.py`

- [ ] **Step 1: Write recurring tests**

Create `tests/test_recurring.py` with concrete async tests named:

- `test_create_cron_recurring_job_computes_next_run`
- `test_create_rrule_recurring_job_computes_next_run`
- `test_pause_resume_cancel_recurring_job`
- `test_materialize_due_recurring_job_creates_occurrence`
- `test_latest_only_misfire_materializes_one_occurrence`

Use cron expression `"*/5 * * * *"` and RRULE `"FREQ=DAILY;COUNT=3"` in tests.

- [ ] **Step 2: Add fixture**

Add to `tests/conftest.py`:

```python
@pytest_asyncio.fixture
async def recurring_service(db_pool, job_repo):
    from app.repository import RecurringRepository
    from app.services import RecurringService

    return RecurringService(RecurringRepository(db_pool), job_repo)
```

- [ ] **Step 3: Implement recurring repository**

Add `RecurringRepository` to `app/repository.py` with these methods:

- `create_recurring_job(self, description, schedule_type, schedule_expr, timezone_name, next_run_at, misfire_policy, overlap_policy) -> RecurringJob`
- `get_recurring_job(self, recurring_job_id: int) -> RecurringJob | None`
- `update_recurring_status(self, recurring_job_id: int, status: RecurringStatus, next_run_at=None) -> RecurringJob`
- `claim_due_recurring_jobs(self, now, limit: int) -> list[RecurringJob]`
- `advance_next_run(self, recurring_job_id: int, next_run_at, materialized_at) -> RecurringJob`
- `list_occurrences(self, recurring_job_id: int, limit=50, offset=0) -> list[Job]`

Use `FOR UPDATE SKIP LOCKED` when claiming active recurring series.

- [ ] **Step 4: Implement recurring service**

Write `app/services.py` with `RecurringService`. It must:

- Validate timezone with `zoneinfo.ZoneInfo`.
- Validate cron by constructing `croniter`.
- Validate RRULE with `dateutil.rrule.rrulestr`.
- Default `misfire_policy` to `latest_only`.
- Default `overlap_policy` to `skip`.
- Compute `next_run_at` from a supplied `now`.
- Materialize due series by creating normal jobs with `recurring_job_id`.
- Advance `next_run_at` after materialization.

Implement `RecurringService` with these methods:

- `create_recurring(self, description, schedule_type, schedule_expr, timezone_name, now, misfire_policy="latest_only", overlap_policy="skip") -> RecurringJob`
- `pause(self, recurring_job_id: int) -> RecurringJob`
- `resume(self, recurring_job_id: int, now) -> RecurringJob`
- `cancel(self, recurring_job_id: int, cancel_pending_occurrences=False) -> RecurringJob`
- `materialize_due(self, now, limit=100) -> list[Job]`

- [ ] **Step 5: Run recurring tests**

Run:

```bash
pytest -q tests/test_recurring.py
```

Expected: pass.

- [ ] **Step 6: Commit**

```bash
git add app/repository.py app/services.py tests/conftest.py tests/test_recurring.py
git commit -m "feat: add recurring scheduler support"
```

---

### Task 6: Job Dependencies

**Files:**
- Modify: `app/repository.py`
- Modify: `app/services.py`
- Create: `tests/test_dependencies.py`

- [ ] **Step 1: Write dependency tests**

Create `tests/test_dependencies.py` with concrete async tests named:

- `test_create_dependency_blocks_child`
- `test_dependency_cycle_is_rejected`
- `test_child_unblocks_when_parent_completed`
- `test_failed_trigger_unblocks_on_failed_parent`
- `test_dependency_list_returns_edges`

- [ ] **Step 2: Add fixture**

Add to `tests/conftest.py`:

```python
@pytest_asyncio.fixture
async def dependency_service(db_pool, job_repo):
    from app.repository import DependencyRepository
    from app.services import DependencyService

    return DependencyService(DependencyRepository(db_pool), job_repo)
```

- [ ] **Step 3: Implement dependency repository**

Add `DependencyRepository` methods:

- `create_dependency(self, parent_job_id: int, child_job_id: int, trigger_status: TriggerStatus) -> JobDependency`
- `list_for_job(self, job_id: int) -> list[JobDependency]`
- `parents_for_child(self, child_job_id: int) -> list[JobDependency]`
- `children_for_parent(self, parent_job_id: int) -> list[JobDependency]`
- `has_path(self, start_job_id: int, target_job_id: int) -> bool`

Implement `has_path` with a recursive CTE so inserting `parent -> child` can reject any existing path from `child` back to `parent`.

- [ ] **Step 4: Implement dependency service**

Add `DependencyService` to `app/services.py` with these methods:

- `create_dependency(self, parent_job_id: int, child_job_id: int, trigger_status="completed") -> JobDependency`
- `list_dependencies(self, job_id: int) -> list[JobDependency]`
- `unblock_satisfied_children(self, parent_job_id: int) -> list[Job]`

Rules:

- Both parent and child must exist.
- Reject self-dependencies.
- Reject cycles.
- Set child status to `blocked` if the child is not terminal and dependencies are unsatisfied.
- A child unblocks only when every parent dependency is satisfied.

- [ ] **Step 5: Run dependency tests**

Run:

```bash
pytest -q tests/test_dependencies.py
```

Expected: pass.

- [ ] **Step 6: Commit**

```bash
git add app/repository.py app/services.py tests/conftest.py tests/test_dependencies.py
git commit -m "feat: add job dependency support"
```

---

### Task 7: Events, Serializers, Schemas, And Tool Registry

**Files:**
- Create: `app/events.py`
- Create: `app/schemas.py`
- Create: `app/registry.py`
- Modify: `app/services.py`
- Create: `tests/test_registry.py`
- Create: `tests/test_mcp_contract.py`

- [ ] **Step 1: Write registry tests**

Create `tests/test_registry.py`:

```python
from app.registry import TOOLS


def test_registry_contains_exact_first_version_tools():
    assert list(TOOLS) == [
        "task.create",
        "task.list",
        "task.status",
        "task.cancel",
        "task.recurring.create",
        "task.recurring.pause",
        "task.recurring.resume",
        "task.recurring.cancel",
        "task.dependency.create",
        "task.dependency.list",
    ]


def test_tool_specs_have_schemas_and_handlers():
    for spec in TOOLS.values():
        assert spec.name
        assert spec.description
        assert spec.input_schema["type"] == "object"
        assert callable(spec.handler)
```

- [ ] **Step 2: Write contract tests through handlers**

Create `tests/test_mcp_contract.py` with concrete async tests that call `dispatch_tool(app_services, name, arguments)`:

- `test_task_create_status_list_cancel_contract`
- `test_recurring_create_pause_resume_cancel_contract`
- `test_dependency_create_list_contract`
- `test_missing_job_returns_clear_error`

Expected output keys:

- `task.create`: `job_id`, `status`, `description`, `scheduled_at`, `created_at`.
- `task.list`: `jobs`, `count`, `limit`, `offset`.
- `task.status`: `job_id`, `status`, `attempts`, `created_at`, `updated_at`.
- `task.cancel`: `job_id`, `status`.

- [ ] **Step 3: Implement serializers and schemas**

Write `app/schemas.py` with:

- `JOB_STATUSES = ["pending", "blocked", "queued", "running", "completed", "failed", "cancelled"]`
- `TASK_CREATE_SCHEMA` containing `description`, `scheduled_at`, optional `idempotency_key`, and optional `depends_on`.
- `TASK_LIST_SCHEMA` containing optional `status`, `recurring_job_id`, `limit`, and `offset`.
- `TASK_STATUS_SCHEMA` containing required integer `job_id`.
- `TASK_CANCEL_SCHEMA` containing required integer `job_id` and optional `reason`.
- `RECURRING_CREATE_SCHEMA` containing `description`, `schedule_type`, `schedule_expr`, `timezone`, optional `misfire_policy`, and optional `overlap_policy`.
- `RECURRING_ID_SCHEMA` containing required integer `recurring_job_id`.
- `RECURRING_CANCEL_SCHEMA` containing required integer `recurring_job_id` and optional boolean `cancel_pending_occurrences`.
- `DEPENDENCY_CREATE_SCHEMA` containing required integer `parent_job_id`, required integer `child_job_id`, and optional `trigger_status`.
- `DEPENDENCY_LIST_SCHEMA` containing required integer `job_id`.
- `job_to_dict(job)` returning `job_id`, `description`, `scheduled_at`, `bucket_start`, `status`, `attempts`, `max_attempts`, `idempotency_key`, `recurring_job_id`, `result`, `error`, `cancel_requested`, and all lifecycle timestamps.
- `recurring_to_dict(recurring_job)` returning `recurring_job_id`, `description`, `schedule_type`, `schedule_expr`, `timezone`, `next_run_at`, `status`, `misfire_policy`, `overlap_policy`, `last_materialized_at`, `created_at`, and `updated_at`.
- `dependency_to_dict(dependency)` returning `dependency_id`, `parent_job_id`, `child_job_id`, `trigger_status`, and `created_at`.
- `event_to_dict(event)` returning `event_id`, `job_id`, `recurring_job_id`, `event_type`, `payload`, and `created_at`.

Use `format_utc` for every datetime. Do not return dataclasses directly.

- [ ] **Step 4: Implement event repository**

Write `app/events.py` with `EventRepository` methods:

- `append(self, event_type, payload, job_id=None, recurring_job_id=None) -> JobEvent`
- `list_for_job(self, job_id: int) -> list[JobEvent]`
- `list_for_recurring_job(self, recurring_job_id: int) -> list[JobEvent]`

Call event appenders from service methods for creates, cancels, recurring materialization, dependency creation, unblocking, completion, failure, and retry.

- [ ] **Step 5: Implement tool handlers and dispatch**

Write `app/registry.py` with this structure:

```python
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]
    handler: Callable[[Any, dict[str, Any]], Awaitable[dict[str, Any]]]
    read_only: bool = False
    destructive: bool = False
    idempotent: bool = False

async def dispatch_tool(services, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    spec = TOOLS.get(name)
    if spec is None:
        raise ValueError(f"Unknown tool: {name}")
    return await spec.handler(services, arguments or {})
```

Do not implement dispatch with if/elif chains.

Define handler functions named `handle_task_create`, `handle_task_list`, `handle_task_status`, `handle_task_cancel`, `handle_recurring_create`, `handle_recurring_pause`, `handle_recurring_resume`, `handle_recurring_cancel`, `handle_dependency_create`, and `handle_dependency_list`. Each handler must call the matching method on `services.tasks`, `services.recurring`, or `services.dependencies`, then serialize the domain object with functions from `app.schemas`. Define `TOOLS` as an ordered dictionary literal with exactly the 10 tool names listed in `test_registry_contains_exact_first_version_tools`.

- [ ] **Step 6: Add app service container fixture**

Add to `tests/conftest.py`:

```python
@pytest_asyncio.fixture
async def app_services(db_pool, job_repo):
    from app.events import EventRepository
    from app.repository import DependencyRepository, RecurringRepository
    from app.services import AppServices, DependencyService, RecurringService, TaskService

    event_repo = EventRepository(db_pool)
    recurring_service = RecurringService(RecurringRepository(db_pool), job_repo, event_repo)
    dependency_service = DependencyService(DependencyRepository(db_pool), job_repo, event_repo)
    task_service = TaskService(job_repo, dependency_service, event_repo)
    return AppServices(
        tasks=task_service,
        recurring=recurring_service,
        dependencies=dependency_service,
        events=event_repo,
    )
```

- [ ] **Step 7: Run registry and contract tests**

Run:

```bash
pytest -q tests/test_registry.py tests/test_mcp_contract.py
```

Expected: pass.

- [ ] **Step 8: Commit**

```bash
git add app/events.py app/schemas.py app/registry.py app/services.py tests/conftest.py tests/test_registry.py tests/test_mcp_contract.py
git commit -m "feat: add mcp tool registry"
```

---

### Task 8: Resources And Prompts

**Files:**
- Create: `app/resources.py`
- Create: `app/prompts.py`
- Create: `tests/test_resources.py`
- Create: `tests/test_prompts.py`

- [ ] **Step 1: Write resource tests**

Create `tests/test_resources.py` with concrete async tests named:

- `test_job_resource_returns_job_details`
- `test_job_events_resource_returns_events`
- `test_recurring_resource_returns_series`
- `test_recurring_occurrences_resource_returns_jobs`

- [ ] **Step 2: Write prompt tests**

Create `tests/test_prompts.py`:

```python
from app.prompts import daily_review, plan_task


def test_daily_review_prompt_contains_date_timezone_and_instructions():
    text = daily_review("2026-05-14", "Asia/Taipei", ["pending", "failed"])
    assert "2026-05-14" in text
    assert "Asia/Taipei" in text
    assert "pending" in text
    assert "failed" in text
    assert "Do not cancel or modify tasks without confirmation." in text


def test_plan_task_prompt_asks_for_proposal_not_creation():
    text = plan_task("Review PR #123 tomorrow", "Asia/Taipei", None)
    assert "Review PR #123 tomorrow" in text
    assert "Do not create tasks yet." in text
```

- [ ] **Step 3: Implement resources**

Write `app/resources.py` with:

- `read_job_resource(services, job_id: int) -> dict`
- `read_job_events_resource(services, job_id: int) -> dict`
- `read_recurring_resource(services, recurring_job_id: int) -> dict`
- `read_recurring_occurrences_resource(services, recurring_job_id: int, limit=50, offset=0) -> dict`

All functions return JSON-serializable dictionaries and raise `NotFoundError` for missing entities.

- [ ] **Step 4: Implement prompts**

Write `app/prompts.py`:

```python
def daily_review(date: str, timezone: str, include_statuses: list[str] | None = None) -> str:
    statuses = ", ".join(include_statuses or ["pending", "failed", "completed"])
    return (
        f"Review my scheduled tasks for {date} in {timezone}.\\n\\n"
        f"Include statuses: {statuses}.\\n\\n"
        "Please summarize completed tasks, identify overdue or failed tasks, "
        "and suggest which tasks should be rescheduled. "
        "Do not cancel or modify tasks without confirmation."
    )


def plan_task(request: str, timezone: str | None = None, start_after: str | None = None) -> str:
    parts = [
        "Break the user request into schedulable task proposals.",
        f"Request: {request}",
    ]
    if timezone:
        parts.append(f"Timezone: {timezone}")
    if start_after:
        parts.append(f"Start after: {start_after}")
    parts.append(
        "For each proposal include description, scheduled_at, dependencies, and recurrence if useful. "
        "Do not create tasks yet. Ask for confirmation first."
    )
    return "\\n".join(parts)
```

- [ ] **Step 5: Run resource and prompt tests**

Run:

```bash
pytest -q tests/test_resources.py tests/test_prompts.py
```

Expected: pass.

- [ ] **Step 6: Commit**

```bash
git add app/resources.py app/prompts.py tests/test_resources.py tests/test_prompts.py
git commit -m "feat: add mcp resources and prompts"
```

---

### Task 9: Watcher, Queue, Worker, And Demo Executor

**Files:**
- Create: `app/queueing.py`
- Create: `app/executor.py`
- Create: `app/watcher.py`
- Create: `app/worker.py`
- Create: `tests/test_scheduler_integration.py`

- [ ] **Step 1: Write integration tests**

Create `tests/test_scheduler_integration.py` with concrete async tests named:

- `test_past_job_completes_with_watcher_and_worker`
- `test_future_job_does_not_complete_early`
- `test_cancelled_future_job_is_not_executed`
- `test_recurring_series_materializes_and_occurrence_completes`
- `test_dependency_child_waits_then_runs`

Use small test settings: watch interval `0.05`, execution delay `0.05`, lease seconds `5`, timeout `5`.

- [ ] **Step 2: Implement queue wrapper**

Write `app/queueing.py`:

```python
import asyncio


def create_job_queue() -> asyncio.Queue[int]:
    return asyncio.Queue()
```

- [ ] **Step 3: Implement demo executor**

Write `app/executor.py`:

```python
import asyncio


class DemoExecutor:
    def __init__(self, delay_seconds: float):
        self.delay_seconds = delay_seconds

    async def execute(self, job, job_repo) -> str:
        steps = max(1, int(self.delay_seconds / 0.1))
        sleep_for = self.delay_seconds / steps
        for _ in range(steps):
            latest = await job_repo.get_job(job.id)
            if latest and latest.cancel_requested:
                return "Demo executor cancelled cooperatively."
            await asyncio.sleep(sleep_for)
        return "Demo executor completed successfully."
```

- [ ] **Step 4: Implement watcher loop**

Write `app/watcher.py`:

```python
import asyncio
import logging

from app.time_utils import utcnow

logger = logging.getLogger(__name__)


async def watcher_loop(services, queue, interval_seconds: float, batch_size: int, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        now = utcnow()
        try:
            await services.recurring.materialize_due(now, limit=batch_size)
            due_jobs = await services.tasks.claim_due_jobs(now, limit=batch_size)
            for job in due_jobs:
                await queue.put(job.id)
        except Exception:
            logger.exception("watcher tick failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except asyncio.TimeoutError:
            pass
```

- [ ] **Step 5: Implement worker loop**

Write `app/worker.py`:

```python
import asyncio
import logging

logger = logging.getLogger(__name__)


async def worker_loop(worker_id: str, services, queue, executor, lease_seconds: int, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            job_id = await asyncio.wait_for(queue.get(), timeout=0.2)
        except asyncio.TimeoutError:
            continue

        try:
            job = await services.tasks.start_job(job_id, worker_id, lease_seconds)
            if job is None:
                continue
            result = await executor.execute(job, services.tasks.job_repo)
            latest = await services.tasks.get_job(job.id)
            if latest.cancel_requested:
                await services.tasks.cancel_running_job(job.id, result)
            else:
                completed = await services.tasks.complete_job(job.id, result)
                await services.dependencies.unblock_satisfied_children(completed.id)
        except Exception as exc:
            logger.exception("worker failed job_id=%s", job_id)
            await services.tasks.fail_or_retry_job(job_id, str(exc))
        finally:
            queue.task_done()
```

- [ ] **Step 6: Add task service methods used by loops**

In `app/services.py`, ensure `TaskService` has:

- `claim_due_jobs(self, now, limit=100)`
- `start_job(self, job_id: int, worker_id: str, lease_seconds: int)`
- `complete_job(self, job_id: int, result: str)`
- `fail_or_retry_job(self, job_id: int, error: str)`
- `cancel_running_job(self, job_id: int, result: str)`

Each method delegates to `JobRepository` and appends events.

- [ ] **Step 7: Run scheduler integration tests**

Run:

```bash
pytest -q tests/test_scheduler_integration.py
```

Expected: pass.

- [ ] **Step 8: Commit**

```bash
git add app/queueing.py app/executor.py app/watcher.py app/worker.py app/services.py tests/test_scheduler_integration.py
git commit -m "feat: add watcher worker pipeline"
```

---

### Task 10: Low-Level MCP Server Integration

**Files:**
- Create: `app/mcp_server.py`
- Modify: `tests/test_mcp_contract.py`
- Modify: `README.md`

- [ ] **Step 1: Add server import smoke test**

Add to `tests/test_mcp_contract.py`:

```python
def test_mcp_server_module_imports():
    import app.mcp_server

    assert app.mcp_server.mcp is not None
```

- [ ] **Step 2: Implement low-level MCP server with lifespan**

Write `app/mcp_server.py`:

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
import asyncio
import json
import logging
import sys
from typing import Any

import mcp.server.stdio as mcp_stdio
import mcp.types as types
from mcp.server.lowlevel import NotificationOptions, Server
from mcp.server.models import InitializationOptions

from app.config import load_settings
from app.db import create_pool, init_schema
from app.events import EventRepository
from app.executor import DemoExecutor
from app.prompts import daily_review, plan_task
from app.queueing import create_job_queue
from app.registry import TOOLS, dispatch_tool
from app.repository import DependencyRepository, JobRepository, RecurringRepository
from app.resources import (
    read_job_events_resource,
    read_job_resource,
    read_recurring_occurrences_resource,
    read_recurring_resource,
)
from app.services import AppServices, DependencyService, RecurringService, TaskService
from app.watcher import watcher_loop
from app.worker import worker_loop


@dataclass
class AppContext:
    services: AppServices
    queue: asyncio.Queue[int]
    stop_event: asyncio.Event
    tasks: list[asyncio.Task]
    pool: object


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


@asynccontextmanager
async def server_lifespan(_server: Server) -> AsyncIterator[AppContext]:
    settings = load_settings()
    configure_logging(settings.log_level)
    pool = await create_pool(settings.database_url)
    await init_schema(pool)

    job_repo = JobRepository(pool)
    recurring_repo = RecurringRepository(pool)
    dependency_repo = DependencyRepository(pool)
    event_repo = EventRepository(pool)
    dependency_service = DependencyService(dependency_repo, job_repo, event_repo)
    recurring_service = RecurringService(recurring_repo, job_repo, event_repo)
    task_service = TaskService(job_repo, dependency_service, event_repo)
    services = AppServices(
        tasks=task_service,
        recurring=recurring_service,
        dependencies=dependency_service,
        events=event_repo,
    )

    await task_service.reset_inflight_jobs_on_startup()
    queue = create_job_queue()
    stop_event = asyncio.Event()
    executor = DemoExecutor(settings.execution_delay_seconds)
    tasks = [
        asyncio.create_task(
            watcher_loop(
                services,
                queue,
                settings.watch_interval_seconds,
                settings.watch_batch_size,
                stop_event,
            )
        )
    ]
    for index in range(settings.worker_count):
        tasks.append(
            asyncio.create_task(
                worker_loop(
                    f"worker-{index + 1}",
                    services,
                    queue,
                    executor,
                    settings.worker_lease_seconds,
                    stop_event,
                )
            )
        )

    try:
        yield AppContext(services=services, queue=queue, stop_event=stop_event, tasks=tasks, pool=pool)
    finally:
        stop_event.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await pool.close()


server = Server("task-scheduler", lifespan=server_lifespan)
mcp = server


def _services():
    return server.request_context.lifespan_context.services


@server.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(
            name=spec.name,
            description=spec.description,
            inputSchema=spec.input_schema,
        )
        for spec in TOOLS.values()
    ]


@server.call_tool()
async def call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    return await dispatch_tool(_services(), name, arguments or {})


@server.list_resource_templates()
async def list_resource_templates() -> list[types.ResourceTemplate]:
    return [
        types.ResourceTemplate(
            uriTemplate="task://jobs/{job_id}",
            name="Job",
            description="Read one scheduled job.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            uriTemplate="task://jobs/{job_id}/events",
            name="Job Events",
            description="Read chronological events for one scheduled job.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            uriTemplate="task://recurring/{recurring_job_id}",
            name="Recurring Job",
            description="Read one recurring job series.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            uriTemplate="task://recurring/{recurring_job_id}/occurrences",
            name="Recurring Occurrences",
            description="Read materialized occurrences for one recurring job series.",
            mimeType="application/json",
        ),
    ]


@server.read_resource()
async def read_resource(uri) -> str:
    raw = str(uri)
    parts = raw.split("/")
    if raw.startswith("task://jobs/") and raw.endswith("/events"):
        data = await read_job_events_resource(_services(), int(parts[3]))
    elif raw.startswith("task://jobs/"):
        data = await read_job_resource(_services(), int(parts[3]))
    elif raw.startswith("task://recurring/") and raw.endswith("/occurrences"):
        data = await read_recurring_occurrences_resource(_services(), int(parts[3]))
    elif raw.startswith("task://recurring/"):
        data = await read_recurring_resource(_services(), int(parts[3]))
    else:
        raise ValueError(f"Unknown resource URI: {raw}")
    return json.dumps(data)


@server.list_prompts()
async def list_prompts() -> list[types.Prompt]:
    return [
        types.Prompt(
            name="daily_review",
            description="Review scheduled tasks for a date.",
            arguments=[
                types.PromptArgument(name="date", required=True),
                types.PromptArgument(name="timezone", required=True),
                types.PromptArgument(name="include_statuses", required=False),
            ],
        ),
        types.Prompt(
            name="plan_task",
            description="Plan schedulable jobs from a user request.",
            arguments=[
                types.PromptArgument(name="request", required=True),
                types.PromptArgument(name="timezone", required=False),
                types.PromptArgument(name="start_after", required=False),
            ],
        ),
    ]


@server.get_prompt()
async def get_prompt(name: str, arguments: dict[str, Any] | None) -> types.GetPromptResult:
    args = arguments or {}
    if name == "daily_review":
        text = daily_review(
            args["date"],
            args["timezone"],
            args.get("include_statuses"),
        )
    elif name == "plan_task":
        text = plan_task(
            args["request"],
            args.get("timezone"),
            args.get("start_after"),
        )
    else:
        raise ValueError(f"Unknown prompt: {name}")
    return types.GetPromptResult(
        messages=[
            types.PromptMessage(
                role="user",
                content=types.TextContent(type="text", text=text),
            )
        ]
    )


async def run() -> None:
    async with mcp_stdio.stdio_server() as (read_stream, write_stream):
        await server.run(
            read_stream,
            write_stream,
            InitializationOptions(
                server_name="task-scheduler",
                server_version="0.1.0",
                capabilities=server.get_capabilities(
                    notification_options=NotificationOptions(),
                    experimental_capabilities={},
                ),
            ),
        )


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
```

If the SDK version exposes lifespan context or resource template types differently, adjust only this file and add a focused test documenting the discovered access pattern.

- [ ] **Step 3: Update README with Inspector commands**

Add:

````markdown
## MCP Inspector

```bash
npx @modelcontextprotocol/inspector python -m app.mcp_server
```

Verify that the tool list includes:

- `task.create`
- `task.list`
- `task.status`
- `task.cancel`
- `task.recurring.create`
- `task.recurring.pause`
- `task.recurring.resume`
- `task.recurring.cancel`
- `task.dependency.create`
- `task.dependency.list`
````

- [ ] **Step 4: Run contract tests and compile**

Run:

```bash
pytest -q tests/test_mcp_contract.py
python -m compileall app tests
```

Expected: pass.

- [ ] **Step 5: Sanity start server**

Run:

```bash
python -m app.mcp_server
```

Expected: no import crash; process waits on stdio. Stop with Ctrl+C.

- [ ] **Step 6: Commit**

```bash
git add app/mcp_server.py tests/test_mcp_contract.py README.md
git commit -m "feat: integrate mcp stdio server"
```

---

### Task 11: Full Verification And Documentation

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Run all automated checks**

Run:

```bash
python -m compileall app tests
pytest -q
```

Expected: all tests pass.

- [ ] **Step 2: Run MCP Inspector manually**

Run:

```bash
npx @modelcontextprotocol/inspector python -m app.mcp_server
```

Manual flow:

1. Connect.
2. Verify all 10 tools are visible.
3. Call `task.create` with `description="Summarize tech news"` and `scheduled_at="2025-01-01T00:00:00"`.
4. Wait up to 10 seconds.
5. Call `task.status` and verify `status="completed"`.
6. Call `task.recurring.create` with cron `"*/5 * * * *"` and timezone `"Asia/Taipei"`.
7. Pause, resume, and cancel that recurring series.
8. Create parent and child future jobs, call `task.dependency.create`, and verify child is blocked until parent completes.
9. Read `task://jobs/{job_id}` and `task://jobs/{job_id}/events`.
10. Render `daily_review_prompt` and `plan_task_prompt`.

- [ ] **Step 3: Document Claude Desktop and Claude Code configuration**

Add README examples using absolute paths:

```json
{
  "mcpServers": {
    "task-scheduler": {
      "command": "/absolute/path/to/task-scheduler-mcp/.venv/bin/python",
      "args": ["-m", "app.mcp_server"],
      "cwd": "/absolute/path/to/task-scheduler-mcp",
      "env": {
        "SCHEDULER_DATABASE_URL": "postgresql://scheduler:scheduler@localhost:54329/scheduler"
      }
    }
  }
}
```

For Claude Code:

```bash
claude mcp add task-scheduler /absolute/path/to/task-scheduler-mcp/.venv/bin/python -m app.mcp_server
```

- [ ] **Step 4: Commit final docs**

```bash
git add README.md
git commit -m "docs: add mcp verification guide"
```

---

## Self-Review Checklist

- Spec coverage: PostgreSQL, one-off jobs, recurring jobs, dependencies, watcher, queue, worker, resources, prompts, tests, and docs are covered.
- No SQLite fallback is introduced.
- No real shell, Codex, Claude, OpenAI, Anthropic, Slack, email, GitHub, or browser executor is implemented.
- Tool registry remains dictionary-based.
- Watcher and worker remain separate.
- Queue stores job IDs only.
- PostgreSQL remains the durable source of truth.
- stdout is reserved for MCP protocol messages.
- No recursive delete command is used.

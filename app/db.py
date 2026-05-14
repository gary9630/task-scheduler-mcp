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

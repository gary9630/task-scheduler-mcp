# Task Scheduler MCP Server Design

Status: approved for first-version design on 2026-05-14.

## Goal

Build a real stdio MCP server for Codex, Claude Code, Claude Desktop, and MCP Inspector that can schedule one-off tasks, recurring tasks, and dependency-linked tasks. The first version uses PostgreSQL for durable state and exposes MCP tools, resources, and prompts.

## Scope

First version includes:

- PostgreSQL-backed scheduler state.
- MCP stdio server using the official Python `mcp` SDK.
- Dictionary-based tool registry.
- One-off job lifecycle: create, list, status, cancel.
- Recurring job series and materialized job occurrences.
- Job dependencies for simple DAG-style chaining.
- Background watcher that claims due jobs and enqueues job IDs.
- In-process `asyncio.Queue` for first-version buffering.
- Worker pool with a safe demo executor.
- Job events for auditability.
- MCP resources for read-only job and event context.
- MCP prompts for daily review and task planning.
- Tests for time handling, repository transitions, registry contract, scheduler integration, resources, and prompts.

First version excludes:

- Arbitrary shell execution from task descriptions.
- Direct Codex, Claude, OpenAI, Anthropic, Slack, email, GitHub, or browser execution adapters.
- Redis/RabbitMQ/Kafka queue services.
- Multi-process worker deployment.
- Multi-tenant authentication and authorization.

Those exclusions are deliberate. The scheduler must first prove that state transitions, time handling, locking, retries, cancellation, and MCP contracts are correct.

## Approaches Considered

### Option 1: SQLite prototype only

This is the smallest implementation and is enough for the original four-tool Inspector flow. It is not the right first design now because recurring jobs, dependencies, resources, and future scale behavior all benefit from stronger transactional primitives and lock semantics.

### Option 2: PostgreSQL single-service scheduler

This is the recommended first version. One Python process owns the MCP server, watcher, in-memory queue, and workers. PostgreSQL is the source of truth and uses transactional claims with `FOR UPDATE SKIP LOCKED`. The design stays simple operationally while matching the data model and concurrency behavior needed later.

### Option 3: Distributed scheduler with external queue

This would use PostgreSQL plus Redis Streams, RabbitMQ, Kafka, or a cloud queue from day one. It is appropriate after the scheduler proves its state model. For first version it adds deployment and failure modes before the core behavior is tested.

## Chosen Architecture

Use Option 2.

```text
Codex / Claude Code / MCP Inspector
        |
        v
app.mcp_server over stdio
        |
        v
Tool Registry -> Tool Handlers
        |
        v
Services / Repositories
        |
        v
PostgreSQL
        |
        v
Watcher -> asyncio.Queue[job_id] -> Workers -> Demo Executor
```

The MCP layer is thin. It lists tools, routes tool calls through the registry, returns resources, and exposes prompts. Scheduler logic lives behind services and repositories so it can be tested without MCP transport.

## Components

### MCP server

Responsibilities:

- Start the stdio MCP server.
- Initialize configuration and PostgreSQL connection pool.
- Register tools, resources, and prompts.
- Start watcher and worker tasks.
- Clean up background tasks and DB connections on shutdown.
- Log only to stderr. stdout is reserved for MCP JSON-RPC.

### Registry

The registry is the single source of truth for tool metadata and dispatch:

```python
TOOLS: dict[str, ToolSpec] = {
    "task.create": ToolSpec(...),
    "task.list": ToolSpec(...),
    "task.status": ToolSpec(...),
    "task.cancel": ToolSpec(...),
    "task.recurring.create": ToolSpec(...),
    "task.recurring.pause": ToolSpec(...),
    "task.recurring.resume": ToolSpec(...),
    "task.recurring.cancel": ToolSpec(...),
    "task.dependency.create": ToolSpec(...),
    "task.dependency.list": ToolSpec(...),
}
```

No if/elif routing. Each `ToolSpec` includes `name`, `description`, `input_schema`, `handler`, and annotations such as `read_only`, `destructive`, and `idempotent`.

### Repository layer

Repositories own SQL and transactional state transitions. Services call repositories; MCP handlers do not write SQL directly.

Repository groups:

- `JobRepository`: one-off job state, claims, starts, completion, cancellation, retry.
- `RecurringRepository`: recurring series state and next occurrence calculation persistence.
- `DependencyRepository`: dependency creation, cycle checks, dependency satisfaction.
- `EventRepository`: append-only job and recurring series events.

### Watcher

The watcher never executes jobs. It does three jobs:

1. Materialize due recurring series into normal job occurrences.
2. Unblock jobs whose dependencies are satisfied.
3. Claim due pending jobs and put job IDs into `asyncio.Queue`.

The watcher uses small batches and PostgreSQL transactions so multiple future watcher instances can coexist safely.

### Queue

First version uses `asyncio.Queue[int]`.

The queue stores job IDs only. Worker logic always re-reads the job from PostgreSQL before execution. PostgreSQL remains the recovery source of truth if the process restarts and the in-memory queue is lost.

### Worker

Workers pull job IDs, transition `queued -> running`, run the demo executor, and write terminal or retry state. Workers must skip jobs that were cancelled after enqueue.

### Demo executor

The first executor sleeps briefly, checks cooperative cancellation, and completes with:

```text
Demo executor completed successfully.
```

Task descriptions are data. The demo executor must not pass descriptions to a shell, network API, or local agent command.

## MCP Surface

### Core tools

`task.create`

- Creates a pending one-off job.
- Accepts `description`, `scheduled_at`, optional `idempotency_key`, optional `depends_on`.
- Treats timezone-less input as UTC.
- Normalizes output timestamps to UTC strings ending in `Z`.
- A past scheduled time still starts as `pending`; watcher claims it later.

`task.list`

- Lists jobs sorted by `id ASC`.
- Supports filters by `status`, `recurring_job_id`, and pagination.
- Clamps `limit` to 100.

`task.status`

- Returns one job by ID, including attempts, result, error, dependencies, and timestamps.
- Missing jobs return a clear tool error.

`task.cancel`

- Cancels pending, blocked, and queued jobs directly.
- Sets `cancel_requested = true` for running jobs.
- Does not mutate terminal jobs.

### Recurring tools

`task.recurring.create`

- Creates a recurring series.
- Supports `schedule_type = "cron"` and `schedule_type = "rrule"`.
- Requires `timezone`.
- Accepts `misfire_policy`: `skip`, `latest_only`, or `catch_up`.
- Accepts `overlap_policy`: `allow`, `skip`, or `queue`.
- Computes and stores `next_run_at`.

`task.recurring.pause`

- Changes an active recurring series to paused.
- Does not cancel already materialized job occurrences.

`task.recurring.resume`

- Changes a paused recurring series to active.
- Recomputes `next_run_at` from the current time and policy.

`task.recurring.cancel`

- Cancels a recurring series.
- Accepts `cancel_pending_occurrences` to also cancel pending, blocked, or queued occurrences.

### Dependency tools

`task.dependency.create`

- Creates an edge from `parent_job_id` to `child_job_id`.
- Supports `trigger_status`: `completed`, `failed`, or `any`.
- Rejects cycles.
- Sets the child to `blocked` if dependencies are not yet satisfied.

`task.dependency.list`

- Lists parent and child dependency edges for a job.

### Resources

Resources are read-only and must never mutate scheduler state.

`task://jobs/{job_id}`

- Returns the same core details as `task.status`.

`task://jobs/{job_id}/events`

- Returns chronological event records for the job.

`task://recurring/{recurring_job_id}`

- Returns recurring series settings, state, and next run time.

`task://recurring/{recurring_job_id}/occurrences`

- Returns materialized occurrences for the series.

### Prompts

`daily_review`

- Arguments: `date`, `timezone`, optional `include_statuses`.
- Produces a review prompt that asks the client model to summarize completed jobs, identify overdue or failed jobs, and suggest reschedules without modifying tasks.

`plan_task`

- Arguments: `request`, optional `timezone`, optional `start_after`.
- Produces a prompt that asks the client model to propose schedulable jobs, dependencies, and recurrence. It does not create jobs by itself.

## PostgreSQL Data Model

Use PostgreSQL as the only durable state store.

### `jobs`

Fields:

- `id BIGSERIAL PRIMARY KEY`
- `description TEXT NOT NULL`
- `scheduled_at TIMESTAMPTZ NOT NULL`
- `bucket_start TIMESTAMPTZ NOT NULL`
- `status TEXT NOT NULL`
- `attempts INTEGER NOT NULL DEFAULT 0`
- `max_attempts INTEGER NOT NULL DEFAULT 3`
- `idempotency_key TEXT UNIQUE`
- `recurring_job_id BIGINT NULL`
- `result TEXT NULL`
- `error TEXT NULL`
- `cancel_requested BOOLEAN NOT NULL DEFAULT FALSE`
- `locked_by TEXT NULL`
- `lease_expires_at TIMESTAMPTZ NULL`
- lifecycle timestamps: `created_at`, `updated_at`, `enqueued_at`, `started_at`, `completed_at`, `cancelled_at`

Statuses:

```text
pending
blocked
queued
running
completed
failed
cancelled
```

Indexes:

- Partial due index on pending jobs: `(scheduled_at, id) WHERE status = 'pending'`
- Bucket/status index: `(bucket_start, status, scheduled_at, id)`
- Status list index: `(status, scheduled_at, id)`
- Recurring occurrence index: `(recurring_job_id, scheduled_at, id)`

### `recurring_jobs`

Fields:

- `id BIGSERIAL PRIMARY KEY`
- `description TEXT NOT NULL`
- `schedule_type TEXT NOT NULL`
- `schedule_expr TEXT NOT NULL`
- `timezone TEXT NOT NULL`
- `next_run_at TIMESTAMPTZ NOT NULL`
- `status TEXT NOT NULL`
- `misfire_policy TEXT NOT NULL`
- `overlap_policy TEXT NOT NULL`
- `last_materialized_at TIMESTAMPTZ NULL`
- `created_at TIMESTAMPTZ NOT NULL`
- `updated_at TIMESTAMPTZ NOT NULL`

Statuses:

```text
active
paused
cancelled
```

### `job_dependencies`

Fields:

- `id BIGSERIAL PRIMARY KEY`
- `parent_job_id BIGINT NOT NULL REFERENCES jobs(id)`
- `child_job_id BIGINT NOT NULL REFERENCES jobs(id)`
- `trigger_status TEXT NOT NULL`
- `created_at TIMESTAMPTZ NOT NULL`
- `UNIQUE(parent_job_id, child_job_id)`

Cycle detection runs before insert. Dependency unblocking only occurs when all parents required by the child are satisfied.

### `job_events`

Append-only audit log:

- `id BIGSERIAL PRIMARY KEY`
- `job_id BIGINT NULL REFERENCES jobs(id)`
- `recurring_job_id BIGINT NULL REFERENCES recurring_jobs(id)`
- `event_type TEXT NOT NULL`
- `payload JSONB NOT NULL DEFAULT '{}'::jsonb`
- `created_at TIMESTAMPTZ NOT NULL`

Events include creation, claim, start, completion, failure, retry, cancellation, recurring materialization, and dependency unblocking.

## Time Handling

All API timestamps are returned as UTC ISO-8601 strings ending in `Z`.

Rules:

- Accept ISO-8601 datetime strings.
- Treat timezone-less input as UTC.
- Store as `TIMESTAMPTZ`.
- Use timezone-aware Python `datetime` objects internally.
- Compute `bucket_start` by truncating `scheduled_at` to the hour in UTC.
- Recurring series store the source timezone because cron and RRULE semantics depend on local calendar time and daylight saving behavior.

## State Transitions

```text
blocked
  -> pending when dependencies are satisfied
  -> cancelled by task.cancel

pending
  -> queued when watcher claims due job
  -> blocked when dependencies are attached and not satisfied
  -> cancelled by task.cancel

queued
  -> running when worker starts
  -> cancelled by task.cancel

running
  -> completed on executor success
  -> pending on retryable failure
  -> failed on final failure
  -> cancelled when cooperative cancellation succeeds

completed / failed / cancelled
  terminal states
```

Terminal states are not mutated by later cancel calls.

## Concurrency And Recovery

Due job claim uses a PostgreSQL transaction:

```sql
WITH due AS (
  SELECT id
  FROM jobs
  WHERE status = 'pending'
    AND scheduled_at <= now()
  ORDER BY scheduled_at ASC, id ASC
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs
SET status = 'queued',
    enqueued_at = now(),
    updated_at = now()
WHERE id IN (SELECT id FROM due)
RETURNING id;
```

Worker start uses a guarded update from `queued` to `running`. Running jobs receive a lease. On startup and during watcher recovery, expired `queued` or `running` jobs are reset to `pending` unless they are terminal. This makes the in-memory queue disposable.

## Recurring Behavior

Recurring jobs are series. Normal jobs are occurrences.

Materialization flow:

1. Watcher finds active series with `next_run_at <= now()`.
2. It applies misfire and overlap policy.
3. It inserts one or more normal jobs with `recurring_job_id`.
4. It advances `next_run_at`.
5. Existing job watcher and workers process occurrences normally.

Default first-version policies:

- `misfire_policy = "latest_only"` if omitted.
- `overlap_policy = "skip"` if omitted.

This avoids a server restart creating an unbounded backlog of old occurrences.

## Dependency Behavior

Dependencies are job-to-job edges. A child job with unsatisfied dependencies is `blocked`, even if its `scheduled_at` is in the past.

Unblocking flow:

1. Worker completes or fails a parent job.
2. Repository writes a terminal event.
3. Dependency resolver checks children for matching trigger statuses.
4. If all required parents are satisfied, the child becomes `pending`.
5. Watcher claims it when its `scheduled_at <= now()`.

The resolver must be idempotent. Replaying a parent event must not duplicate jobs or mutate terminal children.

## Error Handling

Tool errors must be clear and consistent.

Examples:

- Invalid datetime returns an invalid input error.
- Unknown `job_id` returns not found.
- Invalid cron or RRULE expression returns invalid schedule.
- Dependency cycle returns cycle detected.
- Cancelling a terminal job returns its current terminal state, not an error.

Handlers return JSON-serializable dictionaries. Dataclasses and database rows are converted before returning.

## Configuration

Environment variables:

- `SCHEDULER_DATABASE_URL`
- `SCHEDULER_WATCH_INTERVAL_SECONDS`, default `2`
- `SCHEDULER_WATCH_BATCH_SIZE`, default `100`
- `SCHEDULER_WORKER_COUNT`, default `1`
- `SCHEDULER_EXECUTION_DELAY_SECONDS`, default `2`
- `SCHEDULER_WORKER_LEASE_SECONDS`, default `60`
- `SCHEDULER_LOG_LEVEL`, default `INFO`

If `SCHEDULER_DATABASE_URL` is missing, the server exits with a clear error. First version does not silently fall back to SQLite.

## Project Structure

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
```

Migrations can start as an idempotent schema initializer in `app/db.py`. If the schema grows beyond the first version, introduce Alembic.

## Testing Strategy

Unit tests:

- Time parsing, UTC formatting, bucket calculation.
- Registry exact tool names and schemas.
- Prompt generation.
- Resource URI parsing.
- Recurring next-run calculation.
- Dependency cycle detection.

Repository tests:

- Create, list, get, idempotency.
- Cancellation for pending, queued, running, and terminal jobs.
- Due claim with PostgreSQL transaction behavior.
- Start, complete, fail, retry.
- Startup recovery for expired in-flight jobs.
- Dependency unblocking.
- Recurring materialization.

Integration tests:

- Past one-off job completes.
- Future job does not run early.
- Cancelled future job is skipped.
- Recurring series materializes an occurrence.
- Dependency child waits for parent and then runs.
- Resources reflect job and event state.

Manual MCP verification:

- Start `python -m app.mcp_server`.
- Connect with MCP Inspector.
- Verify core and extended tools.
- Create a past job and see it complete.
- Create, pause, resume, and cancel a recurring series.
- Create a parent/child dependency and verify child waits.
- Read job and event resources.
- Render `daily_review` and `plan_task` prompts.

## Security And Safety

- Do not execute task descriptions.
- Do not call external APIs from the first executor.
- Do not print logs to stdout.
- Validate all tool inputs against schemas.
- Treat MCP tool calls as untrusted input.
- Keep audit events for state-changing operations.
- Future real executors require allowlists, sandboxing, timeouts, and explicit human-confirmation semantics for destructive actions.

## Done Definition

The first version is complete when:

- Tests pass against PostgreSQL.
- `python -m app.mcp_server` starts without crashing and waits on stdio.
- MCP Inspector can connect.
- Core and extended tools are visible.
- One-off, recurring, dependency, resource, and prompt flows pass manual verification.
- stdout contains only MCP protocol messages.
- README documents setup, PostgreSQL configuration, test commands, Inspector usage, and Claude/Codex configuration.

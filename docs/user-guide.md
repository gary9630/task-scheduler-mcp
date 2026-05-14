# Task Scheduler MCP User Guide

This guide walks through the verified MCP Inspector, Codex, and Claude Code flows for `task-scheduler-mcp`.

## Prerequisites

Start PostgreSQL and create the test database:

```bash
make db-init-test
```

Run MCP Inspector with the same command used during verification:

```bash
SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test \
  npx @modelcontextprotocol/inspector python -m app.mcp_server
```

The server uses stdio. Keep stdout reserved for MCP JSON-RPC; logs are written to stderr.

## 1. Connect With MCP Inspector

After connecting, verify that the server exposes the expected tools.

![MCP Inspector connected with task scheduler tools listed](assets/01-mcp-inspector-connect-and-list-tools.png)

Expected tools:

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

## 2. Create And Inspect One-Off Tasks

Use `task.create` to schedule one task. A past or current `scheduled_at` starts as `pending`; the watcher claims it shortly after.

![Create a one-off task request](assets/02-task-create-request.png)

The create response returns the new `job_id`, status, description, and timestamps.

![Create task response](assets/03-task-create-response.png)

After a short wait, call `task.status` with the returned `job_id`. The demo executor should complete the task.

![Task status after the demo executor completes](assets/04-task-create-response-after-10s.png)

You can also create a future task. Future jobs remain pending until their scheduled time.

![Create a future task](assets/05-task-create-future.png)

Cancel pending, blocked, or queued tasks with `task.cancel`.

![Cancel a task](assets/06-task-cancel.png)

Use `task.list` to inspect the current queue and historical jobs. Filters include `status`, `recurring_job_id`, `limit`, and `offset`.

![List tasks](assets/07-task-list.png)

## 3. Manage Recurring Tasks

Create recurring tasks with either `cron` or `rrule` schedules. Always provide a timezone.

![Create a recurring task](assets/08-recurring-create.png)

The response includes the recurring series ID, status, policies, and next run timestamp.

![Recurring task creation response](assets/09-recurring-create-response.png)

Pause a recurring series to stop future materialization without deleting existing jobs.

![Pause a recurring task](assets/10-recurring-pause.png)

Resume a paused recurring series to compute a new next run time.

![Resume a recurring task](assets/11-recurring-resume.png)

Cancel a recurring series when no future occurrences should be created.

![Cancel a recurring task](assets/12-recurring-cancel.png)

If `cancel_pending_occurrences` is true, pending, blocked, and queued occurrences are cancelled and each affected occurrence receives a `task.cancelled` event.

## 4. Add Dependencies Between Tasks

Create dependency edges with `task.dependency.create`. The default trigger is `completed`; `failed` and `any` are also supported.

![Create a dependency](assets/13-dependency-create.png)

Use `task.dependency.list` to inspect parent and child edges for a job.

![List dependencies](assets/14-dependency-list.png)

Children stay blocked until all dependency conditions are satisfied. The watcher recovers satisfied blocked jobs before claiming due work.

![A child task blocked by dependency state](assets/15-task-blocked.png)

Important dependency rules:

- `depends_on` children are created as `blocked` before dependency edges are evaluated.
- Jobs with unsatisfied dependencies are not claimable or startable.
- Adding an unsatisfied dependency to a queued job moves it back to `blocked`.
- Adding an unsatisfied dependency to a running job is rejected.

## 5. Read Resources

The server exposes read-only MCP resources for job and recurring state.

![MCP resources in Inspector](assets/16-resources.png)

Resource templates:

- `task://jobs/{job_id}`
- `task://jobs/{job_id}/events`
- `task://recurring/{recurring_job_id}`
- `task://recurring/{recurring_job_id}/occurrences`

## 6. Use Prompts

`daily_review` summarizes scheduled work for a date and timezone.

![daily_review prompt](assets/17-prompt-daily-review.png)

`plan_task` helps convert a natural-language request into task scheduling parameters.

![plan_task prompt](assets/18-prompt-plan-task.png)

## 7. Use The MCP Server From Codex

Install the local server into Codex with an absolute repo path and Python path:

```bash
export REPO_DIR=/absolute/path/to/task-scheduler-mcp
export PYTHON_BIN="$REPO_DIR/.venv/bin/python"

codex mcp add task-scheduler \
  --env SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test \
  --env REPO_DIR="$REPO_DIR" \
  --env PYTHON_BIN="$PYTHON_BIN" \
  -- sh -lc 'cd "$REPO_DIR" && exec "$PYTHON_BIN" -m app.mcp_server'
```

Open a new Codex session after adding the MCP server. The server should appear as enabled.

![Codex MCP server list with task-scheduler enabled](assets/19-codex-mcp.png)

Ask Codex what tools the server exposes. Codex presents tool names through its MCP namespace, so `task.create` appears as `task_create`.

![Codex showing task scheduler MCP tools](assets/20-codex-mcp-tools.png)

## 8. Use The MCP Server From Claude Code

Register the same stdio server in Claude Code:

```bash
export REPO_DIR=/absolute/path/to/task-scheduler-mcp
export PYTHON_BIN="$REPO_DIR/.venv/bin/python"

cd "$REPO_DIR"
claude mcp add task-scheduler "$PYTHON_BIN" -m app.mcp_server
```

Ensure the server process receives `SCHEDULER_DATABASE_URL`.

Claude Code can then inspect the same one-off, dependency, and recurring task tools.

![Claude Code showing task scheduler MCP tools](assets/21-claude-code-mcp-tools.png)

## Troubleshooting

- If tests or MCP Inspector cannot connect, confirm PostgreSQL is listening on `127.0.0.1:54329`.
- If `scheduler_test` is missing, run `make db-init-test`.
- If Codex or Claude Code cannot find the server, use absolute paths for `<REPO_DIR>` and `<PYTHON_BIN>`.
- If a stdio client hangs, verify that server logs are not written to stdout.

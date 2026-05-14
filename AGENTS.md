# AGENTS.md

## Safety

- Do not bulk-delete files or directories.
- Do not use `rm -rf`, `rmdir /s`, `Remove-Item -Recurse`, or equivalent recursive delete commands.
- If a file must be deleted, delete one explicit path at a time. If bulk deletion is needed, stop and ask the user to do it manually.
- Preserve unrelated local changes and untracked files unless the user explicitly asks to include or remove them.

## Current Branch Workflow

- Active development should happen in the normal checkout on `codex/task-scheduler-mcp`.
- The earlier implementation worktree branch `codex/task-scheduler-mcp-impl` was merged back and superseded.
- Prefer updating PR #2 from `codex/task-scheduler-mcp`; PR #1 was closed as superseded.
- Do not create or use a new worktree unless the user explicitly asks for one.

## Local Commands

- Prefer `make` targets for routine development:
  - `make install` creates `.venv` and installs `requirements.txt`.
  - `make db-init-test` starts PostgreSQL and creates `scheduler_test` when missing.
  - `make run` starts the stdio MCP server.
  - `make inspector` launches MCP Inspector.
  - `make check` runs compile, PostgreSQL-backed tests, and an MCP server smoke check.
- Default local URLs:
  - `SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler`
  - `TEST_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test`
- Real verification must set `TEST_DATABASE_URL`; otherwise many PostgreSQL tests are skipped.

## MCP Server Notes

- This project is a Python stdio MCP server backed by PostgreSQL. Do not add a silent SQLite fallback.
- stdout is reserved for MCP JSON-RPC. Server logs must go to stderr.
- The first version intentionally uses a demo executor only. Task descriptions are data and must not be passed to shell commands, network APIs, Codex, Claude, or other external execution adapters.
- MCP client docs should use placeholders such as `<REPO_DIR>`, `<PYTHON_BIN>`, and `$REPO_DIR`, not machine-specific absolute paths.

## Scheduler Correctness Rules

- Jobs created with `depends_on` must start as `blocked` until all dependency edges are inserted and evaluated.
- Dependency graph mutations and unblocking must use the dependency graph advisory lock and row locks.
- `claim_due_jobs` and worker `start_job` must not run jobs with unsatisfied dependencies.
- Adding an unsatisfied dependency to a queued job must move it back to `blocked`.
- Adding an unsatisfied dependency to a running job must be rejected.
- The watcher must recover expired queued/running jobs and satisfied blocked dependencies before claiming due jobs.
- Cancelling a recurring series with pending occurrences must emit `task.cancelled` events for each cancelled occurrence.

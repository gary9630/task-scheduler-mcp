# task-scheduler-mcp
A job scheduler with an MCP interface

![MCP Inspector connected to task scheduler](docs/assets/01-mcp-inspector-connect-and-list-tools.png)

## Documentation

- [Screenshot user guide](docs/user-guide.md)
- [Project overview page](https://gary9630.github.io/task-scheduler-mcp/)

## Development Setup

These commands install the bootstrap dependencies and start the local PostgreSQL
service used by later implementation tasks.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
docker compose up -d postgres
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
export TEST_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler_test
```

`docker-compose.yml` creates the `scheduler` database by default. Use
`make db-init-test` to create the `scheduler_test` database used by the test
suite.

## Make Shortcuts

Routine commands are available through `make`:

```bash
make install       # create .venv and install requirements
make db-init-test  # start PostgreSQL and create scheduler_test if missing
make run           # run the stdio MCP server
make inspector     # launch MCP Inspector
make check         # compile, test, and run a server smoke check
```

Run `make help` for the full list. Override defaults by passing variables, for
example:

```bash
make test TEST_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test
```

## Run

Set `SCHEDULER_DATABASE_URL` before starting the MCP server:

```bash
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
python -m app.mcp_server
```

The server uses stdio transport, so it should appear to wait for input.
Logs must go to stderr because stdout is reserved for MCP JSON-RPC.

For a bounded local smoke check against the test database:

```bash
SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test python -m app.mcp_server
```

Stop the smoke server with `Ctrl-C` after it starts cleanly.

## MCP Inspector

```bash
SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test \
  npx @modelcontextprotocol/inspector python -m app.mcp_server
```

`SCHEDULER_DATABASE_URL` must be set in the environment used by the Inspector.
Server logs are written to stderr so stdout remains reserved for MCP protocol
messages.

Manual Inspector verification flow:

1. Connect.
2. Verify that all 10 tools are visible:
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
3. Call `task.create` with:
   ```json
   {
     "description": "Summarize tech news",
     "scheduled_at": "2025-01-01T00:00:00"
   }
   ```
4. Wait up to 10 seconds.
5. Call `task.status` with the returned `job_id` and verify `status` is `completed`.
6. Call `task.recurring.create` with:
   ```json
   {
     "description": "Recurring digest",
     "schedule_type": "cron",
     "schedule_expr": "*/5 * * * *",
     "timezone": "Asia/Taipei"
   }
   ```
7. Pause, resume, and cancel that recurring series with `task.recurring.pause`,
   `task.recurring.resume`, and `task.recurring.cancel`.
8. Create parent and child future jobs with `task.create`, call
   `task.dependency.create`, and verify the child is blocked until the parent
   completes.
9. Read `task://jobs/{job_id}` and `task://jobs/{job_id}/events`.
10. Render the `daily_review` and `plan_task` prompts.

Resource templates:

- `task://jobs/{job_id}`
- `task://jobs/{job_id}/events`
- `task://recurring/{recurring_job_id}`
- `task://recurring/{recurring_job_id}/occurrences`

Prompts:

- `daily_review`
- `plan_task`

## Claude Desktop

Claude Desktop requires literal absolute paths for `command` and `cwd`.
Replace the placeholders before pasting the JSON:

- `<REPO_DIR>`: absolute path to this checkout, for example
  `/Users/you/src/task-scheduler-mcp`
- `<PYTHON_BIN>`: absolute path to the virtualenv Python for this checkout,
  usually `<REPO_DIR>/.venv/bin/python` on macOS/Linux or
  `<REPO_DIR>\.venv\Scripts\python.exe` on Windows

```json
{
  "mcpServers": {
    "task-scheduler": {
      "command": "<PYTHON_BIN>",
      "args": ["-m", "app.mcp_server"],
      "cwd": "<REPO_DIR>",
      "env": {
        "SCHEDULER_DATABASE_URL": "postgresql://scheduler:scheduler@localhost:54329/scheduler"
      }
    }
  }
}
```

## Claude Code

From the project checkout, define reusable shell variables and register the
stdio server:

```bash
export REPO_DIR=/absolute/path/to/task-scheduler-mcp
export PYTHON_BIN="$REPO_DIR/.venv/bin/python"

cd "$REPO_DIR"
claude mcp add task-scheduler "$PYTHON_BIN" -m app.mcp_server
```

Run Claude Code from the project directory, or configure the server cwd to the
checkout path. The server process still needs:

```bash
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
```

![Claude Code showing task scheduler MCP tools](docs/assets/21-claude-code-mcp-tools.png)

## Codex and Other Stdio Clients

Use the same stdio command and environment:

```bash
export REPO_DIR=/absolute/path/to/task-scheduler-mcp
export PYTHON_BIN="$REPO_DIR/.venv/bin/python"

cd "$REPO_DIR"
SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler \
  "$PYTHON_BIN" -m app.mcp_server
```

For Codex CLI, install the local server with an explicit repo path and Python
path:

```bash
export REPO_DIR=/absolute/path/to/task-scheduler-mcp
export PYTHON_BIN="$REPO_DIR/.venv/bin/python"

codex mcp add task-scheduler \
  --env SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler \
  --env REPO_DIR="$REPO_DIR" \
  --env PYTHON_BIN="$PYTHON_BIN" \
  -- sh -lc 'cd "$REPO_DIR" && exec "$PYTHON_BIN" -m app.mcp_server'
```

![Codex MCP server enabled](docs/assets/19-codex-mcp.png)

![Codex showing task scheduler MCP tools](docs/assets/20-codex-mcp-tools.png)

## GitHub Pages

This repo includes a static project page at `docs/index.html`. The workflow in
`.github/workflows/pages.yml` publishes the `docs/` directory to GitHub Pages
after the branch is merged to `main`, or when the workflow is run manually.

## Test

Run the full project checks:

```bash
python -m compileall app tests
TEST_DATABASE_URL=postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test pytest -q
```

Expected result: both commands exit successfully and all tests pass. If pytest
cannot connect to PostgreSQL, verify that the test database is listening on
`127.0.0.1:54329` and that the `scheduler_test` database exists.

For normal local development, the equivalent environment exports are:

```bash
export SCHEDULER_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler
export TEST_DATABASE_URL=postgresql://scheduler:scheduler@localhost:54329/scheduler_test
```

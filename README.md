# task-scheduler-mcp
A job scheduler with an MCP interface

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

At the Task 1 bootstrap stage, `docker-compose.yml` creates the `scheduler`
database only. The `scheduler_test` database is either created manually for local
test runs or by later test/bootstrap work.

## Run

Set `SCHEDULER_DATABASE_URL` before starting the MCP server:

```bash
python -m app.mcp_server
```

The server uses stdio transport, so it should appear to wait for input.
Logs must go to stderr because stdout is reserved for MCP JSON-RPC.

## MCP Inspector

```bash
npx @modelcontextprotocol/inspector python -m app.mcp_server
```

`SCHEDULER_DATABASE_URL` must be set in the environment used by the Inspector.
Server logs are written to stderr so stdout remains reserved for MCP protocol
messages.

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

## Test

At the Task 1 bootstrap stage, only the package import baseline is available:

```bash
python -m compileall app
```

After the test suite is added, run the full project checks:

```bash
pytest -q
python -m compileall app tests
```

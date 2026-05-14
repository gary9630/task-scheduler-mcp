# task-scheduler-mcp
A job scheduler with an MCP interface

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

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
import json
import logging
import sys
from urllib.parse import parse_qs, urlparse

import asyncpg
import mcp.server.stdio as stdio
import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.server.lowlevel.helper_types import ReadResourceContents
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


@dataclass(frozen=True)
class AppContext:
    services: AppServices
    queue: asyncio.Queue[int]
    stop_event: asyncio.Event
    tasks: list[asyncio.Task]
    pool: asyncpg.Pool


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
        force=True,
    )


@asynccontextmanager
async def server_lifespan(_server: Server) -> AsyncIterator[AppContext]:
    settings = load_settings()
    configure_logging(settings.log_level)
    pool = await create_pool(settings.database_url)
    tasks: list[asyncio.Task] = []
    stop_event: asyncio.Event | None = None
    try:
        await init_schema(pool)
        services = _build_services(pool)
        await _reset_inflight_jobs_on_startup(services.tasks)

        queue = create_job_queue()
        stop_event = asyncio.Event()
        executor = DemoExecutor(settings.execution_delay_seconds)

        tasks.append(
            asyncio.create_task(
                watcher_loop(
                    services,
                    queue,
                    settings.watch_interval_seconds,
                    settings.watch_batch_size,
                    stop_event,
                    recovery_seconds=settings.worker_lease_seconds,
                ),
                name="task-scheduler-watcher",
            )
        )
        for worker_number in range(settings.worker_count):
            tasks.append(
                asyncio.create_task(
                    worker_loop(
                        f"task-scheduler-worker-{worker_number + 1}",
                        services,
                        queue,
                        executor,
                        settings.worker_lease_seconds,
                        stop_event,
                    ),
                    name=f"task-scheduler-worker-{worker_number + 1}",
                )
            )

        yield AppContext(
            services=services,
            queue=queue,
            stop_event=stop_event,
            tasks=tasks,
            pool=pool,
        )
    finally:
        if stop_event is not None:
            stop_event.set()
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await pool.close()


def _build_services(pool: asyncpg.Pool) -> AppServices:
    job_repo = JobRepository(pool)
    recurring_repo = RecurringRepository(pool)
    dependency_repo = DependencyRepository(pool)
    event_repo = EventRepository(pool)

    dependency_service = DependencyService(dependency_repo, job_repo, event_repo)
    recurring_service = RecurringService(recurring_repo, job_repo, event_repo)
    task_service = TaskService(
        job_repo,
        dependency_service=dependency_service,
        event_repo=event_repo,
    )

    return AppServices(
        tasks=task_service,
        recurring=recurring_service,
        dependencies=dependency_service,
        events=event_repo,
    )


async def _reset_inflight_jobs_on_startup(task_service: TaskService) -> None:
    reset = getattr(task_service, "reset_inflight_jobs_on_startup", None)
    if reset is not None:
        await reset()
        return
    await task_service.job_repo.reset_inflight_jobs_on_startup()


server = Server("task-scheduler", lifespan=server_lifespan)
mcp = server


def _services() -> AppServices:
    return server.request_context.lifespan_context.services


@server.list_tools()
async def list_tools() -> list[types.Tool]:
    return [
        types.Tool(
            name=spec.name,
            description=spec.description,
            inputSchema=spec.input_schema,
            annotations=types.ToolAnnotations(
                readOnlyHint=spec.read_only,
                destructiveHint=spec.destructive,
                idempotentHint=spec.idempotent,
            ),
        )
        for spec in TOOLS.values()
    ]


@server.call_tool()
async def call_tool(name: str, arguments: dict | None) -> dict:
    return await dispatch_tool(_services(), name, arguments or {})


@server.list_resources()
async def list_resources() -> list[types.Resource]:
    return []


@server.list_resource_templates()
async def list_resource_templates() -> list[types.ResourceTemplate]:
    return [
        types.ResourceTemplate(
            name="task-job",
            uriTemplate="task://jobs/{job_id}",
            description="Task job details.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            name="task-job-events",
            uriTemplate="task://jobs/{job_id}/events",
            description="Task job events.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            name="task-recurring-job",
            uriTemplate="task://recurring/{recurring_job_id}",
            description="Recurring task details.",
            mimeType="application/json",
        ),
        types.ResourceTemplate(
            name="task-recurring-occurrences",
            uriTemplate="task://recurring/{recurring_job_id}/occurrences",
            description="Recurring task occurrences.",
            mimeType="application/json",
        ),
    ]


@server.read_resource()
async def read_resource(uri) -> list[ReadResourceContents]:
    data = await _read_resource_data(str(uri))
    return [
        ReadResourceContents(
            json.dumps(data, indent=2, sort_keys=True),
            "application/json",
        )
    ]


async def _read_resource_data(uri: str) -> dict:
    parsed = urlparse(uri)
    if parsed.scheme != "task":
        raise ValueError(f"Unsupported resource URI: {uri}")

    parts = [parsed.netloc, *[part for part in parsed.path.split("/") if part]]
    services = _services()
    if len(parts) == 2 and parts[0] == "jobs":
        return await read_job_resource(services, _positive_int(parts[1], "job_id"))
    if len(parts) == 3 and parts[0] == "jobs" and parts[2] == "events":
        return await read_job_events_resource(services, _positive_int(parts[1], "job_id"))
    if len(parts) == 2 and parts[0] == "recurring":
        return await read_recurring_resource(
            services,
            _positive_int(parts[1], "recurring_job_id"),
        )
    if len(parts) == 3 and parts[0] == "recurring" and parts[2] == "occurrences":
        query = parse_qs(parsed.query)
        return await read_recurring_occurrences_resource(
            services,
            _positive_int(parts[1], "recurring_job_id"),
            limit=_optional_nonnegative_int(query, "limit", 50),
            offset=_optional_nonnegative_int(query, "offset", 0),
        )
    raise ValueError(f"Unsupported resource URI: {uri}")


def _positive_int(value: str, field_name: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an integer") from exc
    if parsed < 1:
        raise ValueError(f"{field_name} must be positive")
    return parsed


def _optional_nonnegative_int(query: dict[str, list[str]], field_name: str, default: int) -> int:
    values = query.get(field_name)
    if not values:
        return default
    try:
        parsed = int(values[0])
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an integer") from exc
    if parsed < 0:
        raise ValueError(f"{field_name} must be non-negative")
    return parsed


@server.list_prompts()
async def list_prompts() -> list[types.Prompt]:
    return [
        types.Prompt(
            name="daily_review",
            description="Review scheduled task activity for a date.",
            arguments=[
                types.PromptArgument(name="date", required=True),
                types.PromptArgument(name="timezone", required=True),
                types.PromptArgument(name="include_statuses", required=False),
            ],
        ),
        types.Prompt(
            name="plan_task",
            description="Turn a user request into schedulable task proposals.",
            arguments=[
                types.PromptArgument(name="request", required=True),
                types.PromptArgument(name="timezone", required=False),
                types.PromptArgument(name="start_after", required=False),
            ],
        ),
    ]


@server.get_prompt()
async def get_prompt(name: str, arguments: dict[str, str] | None) -> types.GetPromptResult:
    arguments = arguments or {}
    if name == "daily_review":
        text = daily_review(
            _required_argument(arguments, "date"),
            _required_argument(arguments, "timezone"),
            _statuses_argument(arguments.get("include_statuses")),
        )
        description = "Review scheduled task activity for a date."
    elif name == "plan_task":
        text = plan_task(
            _required_argument(arguments, "request"),
            timezone=arguments.get("timezone"),
            start_after=arguments.get("start_after"),
        )
        description = "Turn a user request into schedulable task proposals."
    else:
        raise ValueError(f"Unknown prompt: {name}")

    return types.GetPromptResult(
        description=description,
        messages=[
            types.PromptMessage(
                role="user",
                content=types.TextContent(type="text", text=text),
            )
        ],
    )


def _required_argument(arguments: dict[str, str], name: str) -> str:
    value = arguments.get(name)
    if value is None or value == "":
        raise ValueError(f"{name} is required")
    return value


def _statuses_argument(value: str | None) -> list[str] | None:
    if not value:
        return None
    return [status.strip() for status in value.split(",") if status.strip()]


async def run() -> None:
    initialization_options: InitializationOptions = server.create_initialization_options()
    async with stdio.stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, initialization_options)


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from app.schemas import (
    DEPENDENCY_CREATE_SCHEMA,
    DEPENDENCY_LIST_SCHEMA,
    RECURRING_CANCEL_SCHEMA,
    RECURRING_CREATE_SCHEMA,
    RECURRING_ID_SCHEMA,
    TASK_CANCEL_SCHEMA,
    TASK_CREATE_SCHEMA,
    TASK_LIST_SCHEMA,
    TASK_STATUS_SCHEMA,
    dependency_to_dict,
    job_to_dict,
    recurring_to_dict,
)
from app.time_utils import parse_datetime_to_utc, utcnow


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


def _task_create_response(job) -> dict[str, Any]:
    serialized = job_to_dict(job)
    return {
        "job_id": serialized["job_id"],
        "status": serialized["status"],
        "description": serialized["description"],
        "scheduled_at": serialized["scheduled_at"],
        "created_at": serialized["created_at"],
    }


def _task_status_response(job) -> dict[str, Any]:
    serialized = job_to_dict(job)
    return {
        "job_id": serialized["job_id"],
        "status": serialized["status"],
        "attempts": serialized["attempts"],
        "created_at": serialized["created_at"],
        "updated_at": serialized["updated_at"],
    }


async def handle_task_create(services, arguments: dict[str, Any]) -> dict[str, Any]:
    job = await services.tasks.create_task(
        description=arguments["description"],
        scheduled_at=parse_datetime_to_utc(arguments["scheduled_at"]),
        idempotency_key=arguments.get("idempotency_key"),
        depends_on=arguments.get("depends_on"),
    )
    return _task_create_response(job)


async def handle_task_list(services, arguments: dict[str, Any]) -> dict[str, Any]:
    requested_limit = arguments.get("limit", 50)
    if requested_limit is None:
        requested_limit = 50
    offset = arguments.get("offset", 0)
    jobs = await services.tasks.list_tasks(
        status=arguments.get("status"),
        recurring_job_id=arguments.get("recurring_job_id"),
        limit=requested_limit,
        offset=offset,
    )
    limit = min(requested_limit, 100)
    return {
        "jobs": [job_to_dict(job) for job in jobs],
        "count": len(jobs),
        "limit": limit,
        "offset": offset,
    }


async def handle_task_status(services, arguments: dict[str, Any]) -> dict[str, Any]:
    job = await services.tasks.get_task(arguments["job_id"])
    return _task_status_response(job)


async def handle_task_cancel(services, arguments: dict[str, Any]) -> dict[str, Any]:
    job = await services.tasks.cancel_task(arguments["job_id"], reason=arguments.get("reason"))
    serialized = job_to_dict(job)
    return {"job_id": serialized["job_id"], "status": serialized["status"]}


async def handle_recurring_create(services, arguments: dict[str, Any]) -> dict[str, Any]:
    recurring = await services.recurring.create_recurring(
        description=arguments["description"],
        schedule_type=arguments["schedule_type"],
        schedule_expr=arguments["schedule_expr"],
        timezone_name=arguments["timezone"],
        now=utcnow(),
        misfire_policy=arguments.get("misfire_policy", "latest_only"),
        overlap_policy=arguments.get("overlap_policy", "skip"),
    )
    return recurring_to_dict(recurring)


async def handle_recurring_pause(services, arguments: dict[str, Any]) -> dict[str, Any]:
    recurring = await services.recurring.pause(arguments["recurring_job_id"])
    return recurring_to_dict(recurring)


async def handle_recurring_resume(services, arguments: dict[str, Any]) -> dict[str, Any]:
    recurring = await services.recurring.resume(arguments["recurring_job_id"], utcnow())
    return recurring_to_dict(recurring)


async def handle_recurring_cancel(services, arguments: dict[str, Any]) -> dict[str, Any]:
    recurring = await services.recurring.cancel(
        arguments["recurring_job_id"],
        cancel_pending_occurrences=arguments.get("cancel_pending_occurrences", False),
    )
    return recurring_to_dict(recurring)


async def handle_dependency_create(services, arguments: dict[str, Any]) -> dict[str, Any]:
    dependency = await services.dependencies.create_dependency(
        arguments["parent_job_id"],
        arguments["child_job_id"],
        trigger_status=arguments.get("trigger_status", "completed"),
    )
    return dependency_to_dict(dependency)


async def handle_dependency_list(services, arguments: dict[str, Any]) -> dict[str, Any]:
    dependencies = await services.dependencies.list_dependencies(arguments["job_id"])
    return {
        "dependencies": [dependency_to_dict(dependency) for dependency in dependencies],
        "count": len(dependencies),
    }


TOOLS = {
    "task.create": ToolSpec(
        name="task.create",
        description="Create a one-off task.",
        input_schema=TASK_CREATE_SCHEMA,
        handler=handle_task_create,
        idempotent=True,
    ),
    "task.list": ToolSpec(
        name="task.list",
        description="List tasks.",
        input_schema=TASK_LIST_SCHEMA,
        handler=handle_task_list,
        read_only=True,
    ),
    "task.status": ToolSpec(
        name="task.status",
        description="Get task status.",
        input_schema=TASK_STATUS_SCHEMA,
        handler=handle_task_status,
        read_only=True,
    ),
    "task.cancel": ToolSpec(
        name="task.cancel",
        description="Cancel a task.",
        input_schema=TASK_CANCEL_SCHEMA,
        handler=handle_task_cancel,
        destructive=True,
        idempotent=True,
    ),
    "task.recurring.create": ToolSpec(
        name="task.recurring.create",
        description="Create a recurring task.",
        input_schema=RECURRING_CREATE_SCHEMA,
        handler=handle_recurring_create,
    ),
    "task.recurring.pause": ToolSpec(
        name="task.recurring.pause",
        description="Pause a recurring task.",
        input_schema=RECURRING_ID_SCHEMA,
        handler=handle_recurring_pause,
        idempotent=True,
    ),
    "task.recurring.resume": ToolSpec(
        name="task.recurring.resume",
        description="Resume a recurring task.",
        input_schema=RECURRING_ID_SCHEMA,
        handler=handle_recurring_resume,
        idempotent=True,
    ),
    "task.recurring.cancel": ToolSpec(
        name="task.recurring.cancel",
        description="Cancel a recurring task.",
        input_schema=RECURRING_CANCEL_SCHEMA,
        handler=handle_recurring_cancel,
        destructive=True,
        idempotent=True,
    ),
    "task.dependency.create": ToolSpec(
        name="task.dependency.create",
        description="Create a task dependency.",
        input_schema=DEPENDENCY_CREATE_SCHEMA,
        handler=handle_dependency_create,
        idempotent=True,
    ),
    "task.dependency.list": ToolSpec(
        name="task.dependency.list",
        description="List dependencies for a task.",
        input_schema=DEPENDENCY_LIST_SCHEMA,
        handler=handle_dependency_list,
        read_only=True,
    ),
}

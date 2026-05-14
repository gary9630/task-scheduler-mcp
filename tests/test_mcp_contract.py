import pytest

from app.errors import NotFoundError
from app.registry import dispatch_tool


SCHEDULED_AT = "2025-01-01T00:00:00Z"


@pytest.mark.asyncio
async def test_task_create_status_list_cancel_contract(app_services):
    created = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "send report", "scheduled_at": SCHEDULED_AT},
    )

    assert set(created) == {
        "job_id",
        "status",
        "description",
        "scheduled_at",
        "created_at",
    }
    assert created["job_id"] == 1
    assert created["status"] == "pending"
    assert created["description"] == "send report"
    assert created["scheduled_at"] == SCHEDULED_AT

    status = await dispatch_tool(app_services, "task.status", {"job_id": created["job_id"]})

    assert set(status) == {"job_id", "status", "attempts", "created_at", "updated_at"}
    assert status["job_id"] == created["job_id"]
    assert status["status"] == "pending"
    assert status["attempts"] == 0

    listed = await dispatch_tool(app_services, "task.list", {"limit": 200, "offset": 0})

    assert set(listed) == {"jobs", "count", "limit", "offset"}
    assert listed["count"] == 1
    assert listed["limit"] == 100
    assert listed["offset"] == 0
    assert listed["jobs"][0]["job_id"] == created["job_id"]

    cancelled = await dispatch_tool(
        app_services,
        "task.cancel",
        {"job_id": created["job_id"], "reason": "not needed"},
    )

    assert set(cancelled) == {"job_id", "status"}
    assert cancelled == {"job_id": created["job_id"], "status": "cancelled"}


@pytest.mark.asyncio
async def test_recurring_create_pause_resume_cancel_contract(app_services):
    created = await dispatch_tool(
        app_services,
        "task.recurring.create",
        {
            "description": "send digest",
            "schedule_type": "cron",
            "schedule_expr": "*/5 * * * *",
            "timezone": "UTC",
        },
    )

    assert created["recurring_job_id"] == 1
    assert created["description"] == "send digest"
    assert created["schedule_type"] == "cron"
    assert created["schedule_expr"] == "*/5 * * * *"
    assert created["timezone"] == "UTC"
    assert created["status"] == "active"
    assert created["next_run_at"]
    assert created["created_at"]
    assert created["updated_at"]

    paused = await dispatch_tool(
        app_services,
        "task.recurring.pause",
        {"recurring_job_id": created["recurring_job_id"]},
    )
    resumed = await dispatch_tool(
        app_services,
        "task.recurring.resume",
        {"recurring_job_id": created["recurring_job_id"]},
    )
    cancelled = await dispatch_tool(
        app_services,
        "task.recurring.cancel",
        {
            "recurring_job_id": created["recurring_job_id"],
            "cancel_pending_occurrences": True,
        },
    )

    assert paused["status"] == "paused"
    assert resumed["status"] == "active"
    assert cancelled["status"] == "cancelled"


@pytest.mark.asyncio
async def test_dependency_create_list_contract(app_services):
    parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "parent", "scheduled_at": SCHEDULED_AT},
    )
    child = await dispatch_tool(
        app_services,
        "task.create",
        {
            "description": "child",
            "scheduled_at": SCHEDULED_AT,
            "depends_on": [parent["job_id"]],
        },
    )
    explicit_parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "explicit parent", "scheduled_at": SCHEDULED_AT},
    )

    created = await dispatch_tool(
        app_services,
        "task.dependency.create",
        {
            "parent_job_id": explicit_parent["job_id"],
            "child_job_id": child["job_id"],
            "trigger_status": "failed",
        },
    )

    assert created["dependency_id"] == 2
    assert created["parent_job_id"] == explicit_parent["job_id"]
    assert created["child_job_id"] == child["job_id"]
    assert created["trigger_status"] == "failed"
    assert created["created_at"]

    listed = await dispatch_tool(
        app_services,
        "task.dependency.list",
        {"job_id": child["job_id"]},
    )

    assert listed["count"] == 2
    assert [dependency["dependency_id"] for dependency in listed["dependencies"]] == [1, 2]


@pytest.mark.asyncio
async def test_missing_job_returns_clear_error(app_services):
    with pytest.raises(NotFoundError, match="Job 999 was not found"):
        await dispatch_tool(app_services, "task.status", {"job_id": 999})

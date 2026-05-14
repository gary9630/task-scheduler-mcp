import asyncio

import pytest

from app.errors import NotFoundError, ValidationError
from app.registry import dispatch_tool
from app.time_utils import parse_datetime_to_utc


SCHEDULED_AT = "2025-01-01T00:00:00Z"
DUE_AT = parse_datetime_to_utc(SCHEDULED_AT)


def test_mcp_server_module_imports():
    import app.mcp_server

    assert app.mcp_server.mcp is not None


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

    assert set(status) == {
        "job_id",
        "description",
        "scheduled_at",
        "bucket_start",
        "status",
        "attempts",
        "max_attempts",
        "idempotency_key",
        "recurring_job_id",
        "result",
        "error",
        "cancel_requested",
        "locked_by",
        "created_at",
        "updated_at",
        "lease_expires_at",
        "enqueued_at",
        "started_at",
        "completed_at",
        "cancelled_at",
        "dependencies",
    }
    assert status["job_id"] == created["job_id"]
    assert status["description"] == "send report"
    assert status["status"] == "pending"
    assert status["attempts"] == 0
    assert status["result"] is None
    assert status["error"] is None
    assert status["locked_by"] is None
    assert status["dependencies"] == []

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


@pytest.mark.asyncio
async def test_task_create_with_invalid_depends_on_does_not_leave_job_or_event(app_services):
    with pytest.raises(NotFoundError, match="Job 999 was not found"):
        await dispatch_tool(
            app_services,
            "task.create",
            {
                "description": "child",
                "scheduled_at": SCHEDULED_AT,
                "depends_on": [999],
            },
        )

    listed = await dispatch_tool(app_services, "task.list", {})

    assert listed["jobs"] == []
    assert listed["count"] == 0


@pytest.mark.asyncio
async def test_task_create_with_duplicate_depends_on_is_rejected_before_job_creation(app_services):
    parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "parent", "scheduled_at": SCHEDULED_AT},
    )

    with pytest.raises(ValidationError, match="depends_on contains duplicate job_id"):
        await dispatch_tool(
            app_services,
            "task.create",
            {
                "description": "child",
                "scheduled_at": SCHEDULED_AT,
                "depends_on": [parent["job_id"], parent["job_id"]],
            },
        )

    listed = await dispatch_tool(app_services, "task.list", {})

    assert [job["description"] for job in listed["jobs"]] == ["parent"]


@pytest.mark.asyncio
async def test_idempotent_task_create_with_depends_on_does_not_duplicate_events(app_services):
    parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "parent", "scheduled_at": SCHEDULED_AT},
    )
    first = await dispatch_tool(
        app_services,
        "task.create",
        {
            "description": "child",
            "scheduled_at": SCHEDULED_AT,
            "idempotency_key": "request-1",
            "depends_on": [parent["job_id"]],
        },
    )
    second = await dispatch_tool(
        app_services,
        "task.create",
        {
            "description": "child",
            "scheduled_at": SCHEDULED_AT,
            "idempotency_key": "request-1",
            "depends_on": [parent["job_id"]],
        },
    )

    assert second["job_id"] == first["job_id"]
    dependencies = await dispatch_tool(
        app_services,
        "task.dependency.list",
        {"job_id": first["job_id"]},
    )
    events = await app_services.events.list_for_job(first["job_id"])

    assert dependencies["count"] == 1
    assert [event.event_type for event in events].count("task.created") == 1
    assert [event.event_type for event in events].count("dependency.created") == 1


@pytest.mark.asyncio
async def test_idempotent_task_create_replay_with_different_depends_on_does_not_mutate(
    app_services,
):
    first_parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "first parent", "scheduled_at": SCHEDULED_AT},
    )
    second_parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "second parent", "scheduled_at": SCHEDULED_AT},
    )
    created = await dispatch_tool(
        app_services,
        "task.create",
        {
            "description": "child",
            "scheduled_at": SCHEDULED_AT,
            "idempotency_key": "request-1",
            "depends_on": [first_parent["job_id"]],
        },
    )
    replay = await dispatch_tool(
        app_services,
        "task.create",
        {
            "description": "child",
            "scheduled_at": SCHEDULED_AT,
            "idempotency_key": "request-1",
            "depends_on": [second_parent["job_id"]],
        },
    )

    dependencies = await dispatch_tool(
        app_services,
        "task.dependency.list",
        {"job_id": created["job_id"]},
    )
    events = await app_services.events.list_for_job(created["job_id"])

    assert replay["job_id"] == created["job_id"]
    assert dependencies["count"] == 1
    assert dependencies["dependencies"][0]["parent_job_id"] == first_parent["job_id"]
    assert [event.event_type for event in events].count("task.created") == 1
    assert [event.event_type for event in events].count("dependency.created") == 1


@pytest.mark.asyncio
async def test_dependency_create_is_idempotent_for_same_trigger(app_services):
    parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "parent", "scheduled_at": SCHEDULED_AT},
    )
    child = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "child", "scheduled_at": SCHEDULED_AT},
    )
    first = await dispatch_tool(
        app_services,
        "task.dependency.create",
        {"parent_job_id": parent["job_id"], "child_job_id": child["job_id"]},
    )
    second = await dispatch_tool(
        app_services,
        "task.dependency.create",
        {"parent_job_id": parent["job_id"], "child_job_id": child["job_id"]},
    )

    assert second == first
    events = await app_services.events.list_for_job(child["job_id"])

    assert [event.event_type for event in events].count("dependency.created") == 1


@pytest.mark.asyncio
async def test_dependency_create_conflicting_trigger_is_rejected(app_services):
    parent = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "parent", "scheduled_at": SCHEDULED_AT},
    )
    child = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "child", "scheduled_at": SCHEDULED_AT},
    )
    await dispatch_tool(
        app_services,
        "task.dependency.create",
        {"parent_job_id": parent["job_id"], "child_job_id": child["job_id"]},
    )

    with pytest.raises(ValidationError, match="dependency already exists with a different trigger_status"):
        await dispatch_tool(
            app_services,
            "task.dependency.create",
            {
                "parent_job_id": parent["job_id"],
                "child_job_id": child["job_id"],
                "trigger_status": "failed",
            },
        )


@pytest.mark.asyncio
async def test_terminal_cancel_does_not_emit_cancellation_event(app_services, job_repo):
    completed = await job_repo.create_job("done", DUE_AT, status="completed")

    cancelled = await dispatch_tool(
        app_services,
        "task.cancel",
        {"job_id": completed.id, "reason": "too late"},
    )
    events = await app_services.events.list_for_job(completed.id)

    assert cancelled == {"job_id": completed.id, "status": "completed"}
    assert [event.event_type for event in events] == []


@pytest.mark.asyncio
async def test_completion_failure_retry_events_require_running_transition(app_services, job_repo):
    completed = await job_repo.create_job("done", DUE_AT, status="completed")
    pending_retry = await job_repo.create_job("pending", DUE_AT)
    failed = await job_repo.create_job("failed", DUE_AT, status="failed", max_attempts=1)

    await app_services.tasks.complete_task(completed.id, "again")
    await app_services.tasks.fail_or_retry_task(pending_retry.id, "not running")
    await app_services.tasks.fail_or_retry_task(failed.id, "again")

    assert await app_services.events.list_for_job(completed.id) == []
    assert await app_services.events.list_for_job(pending_retry.id) == []
    assert await app_services.events.list_for_job(failed.id) == []


@pytest.mark.asyncio
async def test_concurrent_task_cancel_emits_single_lifecycle_event(app_services, monkeypatch):
    created = await dispatch_tool(
        app_services,
        "task.create",
        {"description": "cancel once", "scheduled_at": SCHEDULED_AT},
    )
    calls = 0
    release = asyncio.Event()
    if hasattr(app_services.tasks.job_repo, "cancel_job_with_change"):
        original_cancel = app_services.tasks.job_repo.cancel_job_with_change
        patched_name = "cancel_job_with_change"
    else:
        original_cancel = app_services.tasks.job_repo.cancel_job
        patched_name = "cancel_job"

    async def cancel_after_both_call(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            release.set()
        await release.wait()
        return await original_cancel(*args, **kwargs)

    monkeypatch.setattr(app_services.tasks.job_repo, patched_name, cancel_after_both_call)

    await asyncio.gather(
        dispatch_tool(app_services, "task.cancel", {"job_id": created["job_id"]}),
        dispatch_tool(app_services, "task.cancel", {"job_id": created["job_id"]}),
    )
    events = await app_services.events.list_for_job(created["job_id"])

    assert [event.event_type for event in events].count("task.cancelled") == 1


@pytest.mark.asyncio
async def test_recurring_noop_pause_cancel_do_not_emit_duplicate_events(app_services):
    recurring = await dispatch_tool(
        app_services,
        "task.recurring.create",
        {
            "description": "send digest",
            "schedule_type": "cron",
            "schedule_expr": "*/5 * * * *",
            "timezone": "UTC",
        },
    )

    await dispatch_tool(
        app_services,
        "task.recurring.pause",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    await dispatch_tool(
        app_services,
        "task.recurring.pause",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    await dispatch_tool(
        app_services,
        "task.recurring.resume",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    await dispatch_tool(
        app_services,
        "task.recurring.cancel",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    await dispatch_tool(
        app_services,
        "task.recurring.pause",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    await dispatch_tool(
        app_services,
        "task.recurring.cancel",
        {"recurring_job_id": recurring["recurring_job_id"]},
    )
    events = await app_services.events.list_for_recurring_job(recurring["recurring_job_id"])

    assert [event.event_type for event in events].count("recurring.paused") == 1
    assert [event.event_type for event in events].count("recurring.resumed") == 1
    assert [event.event_type for event in events].count("recurring.cancelled") == 1


@pytest.mark.asyncio
async def test_dispatch_validation_errors_are_clear(app_services):
    invalid_calls = [
        ("task.create", {}, "description is required"),
        (
            "task.create",
            {"description": "bad", "scheduled_at": "not-a-date"},
            "scheduled_at must be a valid ISO-8601 datetime",
        ),
        ("task.status", {"job_id": "1"}, "job_id must be an integer"),
        ("task.list", {"status": "paused"}, "status is invalid"),
        ("task.list", {"limit": -1}, "limit must be at least 0"),
        ("task.recurring.create", {"description": "x"}, "schedule_type is required"),
        (
            "task.recurring.create",
            {
                "description": "x",
                "schedule_type": "interval",
                "schedule_expr": "* * * * *",
                "timezone": "UTC",
            },
            "schedule_type is invalid",
        ),
        (
            "task.recurring.cancel",
            {"recurring_job_id": 1, "cancel_pending_occurrences": "true"},
            "cancel_pending_occurrences must be a boolean",
        ),
    ]

    for tool_name, arguments, message in invalid_calls:
        with pytest.raises(ValidationError, match=message):
            await dispatch_tool(app_services, tool_name, arguments)

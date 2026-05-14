import pytest

from app.errors import NotFoundError, ValidationError
from app.resources import (
    read_job_events_resource,
    read_job_resource,
    read_recurring_occurrences_resource,
    read_recurring_resource,
)
from app.time_utils import parse_datetime_to_utc


NOW = parse_datetime_to_utc("2025-01-01T00:00:00Z")
FIVE_AFTER = parse_datetime_to_utc("2025-01-01T00:05:00Z")
TEN_AFTER = parse_datetime_to_utc("2025-01-01T00:10:00Z")


@pytest.mark.asyncio
async def test_job_resource_returns_job_details(app_services):
    parent = await app_services.tasks.create_task("prepare report", NOW)
    job = await app_services.tasks.create_task("send report", NOW, depends_on=[parent.id])

    resource = await read_job_resource(app_services, job.id)

    assert set(resource) == {"job"}
    assert resource["job"]["job_id"] == job.id
    assert resource["job"]["description"] == "send report"
    assert resource["job"]["scheduled_at"] == "2025-01-01T00:00:00Z"
    assert resource["job"]["status"] == "blocked"
    assert resource["job"]["dependencies"] == [
        {
            "dependency_id": 1,
            "parent_job_id": parent.id,
            "child_job_id": job.id,
            "trigger_status": "completed",
            "created_at": resource["job"]["dependencies"][0]["created_at"],
        }
    ]

    with pytest.raises(NotFoundError, match="Job 999 was not found"):
        await read_job_resource(app_services, 999)


@pytest.mark.asyncio
async def test_job_events_resource_returns_events(app_services):
    job = await app_services.tasks.create_task("send report", NOW)
    await app_services.tasks.cancel_task(job.id, reason="not needed")

    resource = await read_job_events_resource(app_services, job.id)

    assert set(resource) == {"job", "events", "count"}
    assert resource["job"]["job_id"] == job.id
    assert resource["count"] == 2
    assert [event["event_type"] for event in resource["events"]] == [
        "task.created",
        "task.cancelled",
    ]
    assert resource["events"][0]["job_id"] == job.id

    with pytest.raises(NotFoundError, match="Job 999 was not found"):
        await read_job_events_resource(app_services, 999)


@pytest.mark.asyncio
async def test_recurring_resource_returns_series(app_services):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        "cron",
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    resource = await read_recurring_resource(app_services, recurring.id)

    assert set(resource) == {"recurring_job"}
    assert resource["recurring_job"]["recurring_job_id"] == recurring.id
    assert resource["recurring_job"]["description"] == "send digest"
    assert resource["recurring_job"]["schedule_type"] == "cron"
    assert resource["recurring_job"]["timezone"] == "UTC"
    assert resource["recurring_job"]["status"] == "active"

    with pytest.raises(NotFoundError, match="Recurring job 999 was not found"):
        await read_recurring_resource(app_services, 999)


@pytest.mark.asyncio
async def test_recurring_occurrences_resource_returns_jobs(app_services):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        "cron",
        "*/5 * * * *",
        "UTC",
        NOW,
        overlap_policy="queue",
    )
    await app_services.recurring.materialize_due(FIVE_AFTER)
    await app_services.recurring.materialize_due(TEN_AFTER)

    resource = await read_recurring_occurrences_resource(
        app_services,
        recurring.id,
        limit=1,
        offset=1,
    )

    assert set(resource) == {"recurring_job", "jobs", "count", "limit", "offset"}
    assert resource["recurring_job"]["recurring_job_id"] == recurring.id
    assert resource["count"] == 1
    assert resource["limit"] == 1
    assert resource["offset"] == 1
    assert resource["jobs"][0]["recurring_job_id"] == recurring.id
    assert resource["jobs"][0]["scheduled_at"] == "2025-01-01T00:10:00Z"

    with pytest.raises(NotFoundError, match="Recurring job 999 was not found"):
        await read_recurring_occurrences_resource(app_services, 999)


@pytest.mark.asyncio
async def test_recurring_occurrences_resource_caps_limit_at_100(app_services):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        "cron",
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    resource = await read_recurring_occurrences_resource(
        app_services,
        recurring.id,
        limit=200,
        offset=0,
    )

    assert resource["limit"] == 100
    assert resource["offset"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limit", "message"),
    [
        ("100", "limit must be an integer"),
        (True, "limit must be an integer"),
        (-1, "limit must be non-negative"),
    ],
)
async def test_recurring_occurrences_resource_validates_limit(app_services, limit, message):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        "cron",
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    with pytest.raises(ValidationError, match=message):
        await read_recurring_occurrences_resource(
            app_services,
            recurring.id,
            limit=limit,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("offset", "message"),
    [
        ("0", "offset must be an integer"),
        (False, "offset must be an integer"),
        (-1, "offset must be non-negative"),
    ],
)
async def test_recurring_occurrences_resource_validates_offset(app_services, offset, message):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        "cron",
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    with pytest.raises(ValidationError, match=message):
        await read_recurring_occurrences_resource(
            app_services,
            recurring.id,
            offset=offset,
        )

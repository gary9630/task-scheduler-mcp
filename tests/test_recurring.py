import asyncio
from datetime import timezone
from zoneinfo import ZoneInfo

import pytest

from app.errors import ValidationError
from app.models import JobStatus, RecurringStatus, ScheduleType
from app.time_utils import bucket_start_for, parse_datetime_to_utc


NOW = parse_datetime_to_utc("2025-01-01T00:00:00Z")
FIVE_AFTER = parse_datetime_to_utc("2025-01-01T00:05:00Z")
TEN_AFTER = parse_datetime_to_utc("2025-01-01T00:10:00Z")
ONE_HOUR = parse_datetime_to_utc("2025-01-01T01:00:00Z")
ONE_HOUR_FIVE = parse_datetime_to_utc("2025-01-01T01:05:00Z")


@pytest.mark.asyncio
async def test_create_cron_recurring_job_computes_next_run(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    assert recurring.id == 1
    assert recurring.description == "send digest"
    assert recurring.schedule_type == ScheduleType.CRON
    assert recurring.schedule_expr == "*/5 * * * *"
    assert recurring.timezone == "UTC"
    assert recurring.status == RecurringStatus.ACTIVE
    assert recurring.next_run_at == FIVE_AFTER


@pytest.mark.asyncio
async def test_create_rrule_recurring_job_computes_next_run(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send daily digest",
        ScheduleType.RRULE,
        "FREQ=DAILY;COUNT=3",
        "UTC",
        NOW,
    )

    assert recurring.schedule_type == ScheduleType.RRULE
    assert "DTSTART;TZID=UTC:20250102T000000" in recurring.schedule_expr
    assert "RRULE:FREQ=DAILY;COUNT=3" in recurring.schedule_expr
    assert recurring.next_run_at == parse_datetime_to_utc("2025-01-02T00:00:00Z")


@pytest.mark.asyncio
async def test_rrule_preserves_local_time_across_dst(recurring_service):
    new_york = ZoneInfo("America/New_York")
    recurring = await recurring_service.create_recurring(
        "send morning digest",
        ScheduleType.RRULE,
        "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;COUNT=3",
        "America/New_York",
        parse_datetime_to_utc("2025-03-07T15:00:00Z"),
        overlap_policy="allow",
    )

    first = await recurring_service.materialize_due(parse_datetime_to_utc("2025-03-08T14:00:00Z"))
    second = await recurring_service.materialize_due(parse_datetime_to_utc("2025-03-09T13:00:00Z"))
    third = await recurring_service.materialize_due(parse_datetime_to_utc("2025-03-10T13:00:00Z"))
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    occurrences = [first[0], second[0], third[0]]

    assert "DTSTART;TZID=America/New_York:20250308T090000" in recurring.schedule_expr
    assert [job.scheduled_at.astimezone(new_york).hour for job in occurrences] == [9, 9, 9]
    assert [job.scheduled_at for job in occurrences] == [
        parse_datetime_to_utc("2025-03-08T14:00:00Z"),
        parse_datetime_to_utc("2025-03-09T13:00:00Z"),
        parse_datetime_to_utc("2025-03-10T13:00:00Z"),
    ]
    assert refreshed.status == RecurringStatus.CANCELLED


@pytest.mark.asyncio
async def test_rrule_floating_dtstart_uses_supplied_timezone(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send morning digest",
        ScheduleType.RRULE,
        "DTSTART:20250308T090000\nRRULE:FREQ=DAILY;COUNT=2",
        "America/New_York",
        parse_datetime_to_utc("2025-03-07T15:00:00Z"),
        overlap_policy="allow",
    )

    first = await recurring_service.materialize_due(parse_datetime_to_utc("2025-03-08T14:00:00Z"))
    second = await recurring_service.materialize_due(parse_datetime_to_utc("2025-03-09T13:00:00Z"))

    assert "DTSTART;TZID=America/New_York:20250308T090000" in recurring.schedule_expr
    assert [first[0].scheduled_at, second[0].scheduled_at] == [
        parse_datetime_to_utc("2025-03-08T14:00:00Z"),
        parse_datetime_to_utc("2025-03-09T13:00:00Z"),
    ]


@pytest.mark.asyncio
async def test_create_recurring_normalizes_timezone_name(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.RRULE,
        "FREQ=DAILY;COUNT=2",
        " UTC ",
        NOW,
    )

    assert recurring.timezone == "UTC"
    assert "DTSTART;TZID=UTC:" in recurring.schedule_expr
    assert "DTSTART;TZID= UTC :" not in recurring.schedule_expr


@pytest.mark.asyncio
async def test_queue_overlap_materializes_pending_occurrences(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
        overlap_policy="queue",
    )

    first = await recurring_service.materialize_due(FIVE_AFTER)
    second = await recurring_service.materialize_due(TEN_AFTER)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert [job.scheduled_at for job in first] == [FIVE_AFTER]
    assert [job.scheduled_at for job in second] == [TEN_AFTER]
    assert [job.status for job in listed] == [JobStatus.PENDING, JobStatus.PENDING]


@pytest.mark.asyncio
async def test_pause_resume_cancel_recurring_job(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    paused = await recurring_service.pause(recurring.id)
    resumed = await recurring_service.resume(
        recurring.id,
        parse_datetime_to_utc("2025-01-01T00:02:00Z"),
    )
    cancelled = await recurring_service.cancel(recurring.id)

    assert paused.status == RecurringStatus.PAUSED
    assert resumed.status == RecurringStatus.ACTIVE
    assert resumed.next_run_at == FIVE_AFTER
    assert cancelled.status == RecurringStatus.CANCELLED


@pytest.mark.asyncio
async def test_recurring_status_with_change_reports_only_real_transitions(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    paused, pause_changed = await recurring_service.recurring_repo.update_recurring_status_with_change(
        recurring.id,
        RecurringStatus.PAUSED,
        only_status=RecurringStatus.ACTIVE,
    )
    repeated_pause, repeated_pause_changed = (
        await recurring_service.recurring_repo.update_recurring_status_with_change(
            recurring.id,
            RecurringStatus.PAUSED,
            only_status=RecurringStatus.ACTIVE,
        )
    )
    cancelled, cancel_changed = await recurring_service.recurring_repo.cancel_recurring_job_with_change(
        recurring.id
    )
    repeated_cancel, repeated_cancel_changed = (
        await recurring_service.recurring_repo.cancel_recurring_job_with_change(recurring.id)
    )

    assert paused.status == RecurringStatus.PAUSED
    assert pause_changed is True
    assert repeated_pause.status == RecurringStatus.PAUSED
    assert repeated_pause_changed is False
    assert cancelled.status == RecurringStatus.CANCELLED
    assert cancel_changed is True
    assert repeated_cancel.status == RecurringStatus.CANCELLED
    assert repeated_cancel_changed is False


@pytest.mark.asyncio
async def test_same_status_recurring_update_preserves_next_run_metadata(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    updated, changed = await recurring_service.recurring_repo.update_recurring_status_with_change(
        recurring.id,
        RecurringStatus.ACTIVE,
        next_run_at=TEN_AFTER,
    )
    public_updated = await recurring_service.recurring_repo.update_recurring_status(
        recurring.id,
        RecurringStatus.ACTIVE,
        next_run_at=ONE_HOUR,
    )

    assert updated.status == RecurringStatus.ACTIVE
    assert updated.next_run_at == TEN_AFTER
    assert changed is False
    assert public_updated.status == RecurringStatus.ACTIVE
    assert public_updated.next_run_at == ONE_HOUR


@pytest.mark.asyncio
async def test_cancelled_recurring_update_preserves_last_materialized_metadata(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )
    cancelled, cancel_changed = await recurring_service.recurring_repo.cancel_recurring_job_with_change(
        recurring.id
    )

    updated, changed = await recurring_service.recurring_repo.cancel_recurring_job_with_change(
        recurring.id,
        last_materialized_at=TEN_AFTER,
    )
    public_updated = await recurring_service.recurring_repo.cancel_recurring_job(
        recurring.id,
        last_materialized_at=ONE_HOUR,
    )

    assert cancelled.status == RecurringStatus.CANCELLED
    assert cancel_changed is True
    assert updated.status == RecurringStatus.CANCELLED
    assert updated.last_materialized_at == TEN_AFTER
    assert changed is False
    assert public_updated.status == RecurringStatus.CANCELLED
    assert public_updated.last_materialized_at == ONE_HOUR


@pytest.mark.asyncio
async def test_pause_resume_do_not_reactivate_cancelled_recurring_job(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    cancelled = await recurring_service.cancel(recurring.id)
    pause_after_cancel = await recurring_service.pause(recurring.id)
    resume_after_cancel = await recurring_service.resume(recurring.id, NOW)

    assert cancelled.status == RecurringStatus.CANCELLED
    assert pause_after_cancel.status == RecurringStatus.CANCELLED
    assert resume_after_cancel.status == RecurringStatus.CANCELLED


@pytest.mark.asyncio
async def test_claim_due_recurring_jobs_returns_due_series_without_conn(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    claimed = await recurring_service.recurring_repo.claim_due_recurring_jobs(FIVE_AFTER, limit=1)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)

    assert claimed == [recurring]
    assert refreshed.next_run_at == FIVE_AFTER


@pytest.mark.asyncio
async def test_claim_due_recurring_jobs_requires_active_transaction_conn(recurring_service, db_pool):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    async with db_pool.acquire() as conn:
        with pytest.raises(ValidationError):
            await recurring_service.recurring_repo.claim_due_recurring_jobs(
                FIVE_AFTER,
                limit=1,
                conn=conn,
            )
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)

    assert refreshed.next_run_at == FIVE_AFTER


@pytest.mark.asyncio
async def test_materialize_due_recurring_job_creates_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    occurrences = await recurring_service.materialize_due(FIVE_AFTER)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(occurrences) == 1
    assert occurrences[0].description == "send digest"
    assert occurrences[0].status == JobStatus.PENDING
    assert occurrences[0].scheduled_at == FIVE_AFTER
    assert occurrences[0].scheduled_at.tzinfo == timezone.utc
    assert occurrences[0].recurring_job_id == recurring.id
    assert refreshed.next_run_at == TEN_AFTER
    assert listed == occurrences


@pytest.mark.asyncio
async def test_materialize_due_is_idempotent_for_same_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
        overlap_policy="allow",
    )

    first = await recurring_service.materialize_due(FIVE_AFTER)
    await recurring_service.recurring_repo.advance_next_run(recurring.id, FIVE_AFTER)
    second = await recurring_service.materialize_due(FIVE_AFTER)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(first) == 1
    assert len(second) == 1
    assert first[0].id == second[0].id
    assert first[0].idempotency_key == "recurring:1:2025-01-01T00:05:00Z"
    assert listed == first


@pytest.mark.asyncio
async def test_materialize_due_rejects_conflicting_recurring_idempotency_key(
    recurring_service,
    db_pool,
):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
        overlap_policy="allow",
    )
    now = parse_datetime_to_utc("2025-01-01T00:01:00Z")

    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO jobs (
              description,
              scheduled_at,
              bucket_start,
              status,
              attempts,
              max_attempts,
              idempotency_key,
              created_at,
              updated_at
            )
            VALUES ($1, $2, $3, 'pending', 0, 3, $4, $5, $5);
            """,
            "hijack",
            FIVE_AFTER,
            bucket_start_for(FIVE_AFTER),
            "recurring:1:2025-01-01T00:05:00Z",
            now,
        )

    with pytest.raises(ValidationError):
        await recurring_service.materialize_due(FIVE_AFTER)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert refreshed.next_run_at == FIVE_AFTER
    assert listed == []


@pytest.mark.asyncio
async def test_skip_misfire_advances_without_creating_missed_occurrence(recurring_service):
    start = parse_datetime_to_utc("2024-12-31T23:58:00Z")
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/1 * * * *",
        "UTC",
        start,
        misfire_policy="skip",
        overlap_policy="allow",
    )

    occurrences = await recurring_service.materialize_due(NOW)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert occurrences == []
    assert listed == []
    assert refreshed.next_run_at > NOW
    assert refreshed.last_materialized_at is None


@pytest.mark.asyncio
async def test_catch_up_misfire_materializes_one_due_occurrence_per_call(recurring_service):
    start = parse_datetime_to_utc("2024-12-31T23:55:00Z")
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/1 * * * *",
        "UTC",
        start,
        misfire_policy="catch_up",
        overlap_policy="allow",
    )

    first = await recurring_service.materialize_due(NOW)
    after_first = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    first_listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)
    second = await recurring_service.materialize_due(NOW)
    after_second = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert [job.scheduled_at for job in first] == [
        parse_datetime_to_utc("2024-12-31T23:56:00Z")
    ]
    assert len(first_listed) == 1
    assert after_first.next_run_at == parse_datetime_to_utc("2024-12-31T23:57:00Z")
    assert after_first.next_run_at <= NOW
    assert [job.scheduled_at for job in second] == [
        parse_datetime_to_utc("2024-12-31T23:57:00Z")
    ]
    assert after_second.next_run_at == parse_datetime_to_utc("2024-12-31T23:58:00Z")
    assert after_second.next_run_at <= NOW
    assert [job.scheduled_at for job in listed] == [
        parse_datetime_to_utc("2024-12-31T23:56:00Z"),
        parse_datetime_to_utc("2024-12-31T23:57:00Z"),
    ]


@pytest.mark.asyncio
async def test_finite_rrule_cancels_after_last_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send daily digest",
        ScheduleType.RRULE,
        "FREQ=DAILY;COUNT=2",
        "UTC",
        NOW,
        overlap_policy="allow",
    )

    first = await recurring_service.materialize_due(parse_datetime_to_utc("2025-01-02T00:00:00Z"))
    second = await recurring_service.materialize_due(parse_datetime_to_utc("2025-01-03T00:00:00Z"))
    third = await recurring_service.materialize_due(parse_datetime_to_utc("2025-01-04T00:00:00Z"))
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(first) == 1
    assert len(second) == 1
    assert third == []
    assert refreshed.status == RecurringStatus.CANCELLED
    assert refreshed.last_materialized_at == second[0].scheduled_at
    assert [job.id for job in listed] == [first[0].id, second[0].id]


@pytest.mark.asyncio
async def test_concurrent_materialize_due_does_not_duplicate_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    batches = await asyncio.gather(
        recurring_service.materialize_due(FIVE_AFTER),
        recurring_service.materialize_due(FIVE_AFTER),
    )
    occurrences = [job for batch in batches for job in batch]
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(occurrences) == 1
    assert listed == occurrences


@pytest.mark.asyncio
async def test_skip_overlap_advances_without_creating_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )
    first_occurrences = await recurring_service.materialize_due(FIVE_AFTER)

    second_occurrences = await recurring_service.materialize_due(TEN_AFTER)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(first_occurrences) == 1
    assert second_occurrences == []
    assert refreshed.next_run_at == parse_datetime_to_utc("2025-01-01T00:15:00Z")
    assert refreshed.last_materialized_at == first_occurrences[0].scheduled_at
    assert listed == first_occurrences


@pytest.mark.asyncio
async def test_skip_overlap_advances_past_now_for_catch_up_misfire(recurring_service):
    start = parse_datetime_to_utc("2024-12-31T23:58:00Z")
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/1 * * * *",
        "UTC",
        start,
        misfire_policy="catch_up",
        overlap_policy="skip",
    )
    existing = await recurring_service.job_repo.create_job(
        "existing occurrence",
        recurring.next_run_at,
        recurring_job_id=recurring.id,
    )

    occurrences = await recurring_service.materialize_due(NOW)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert occurrences == []
    assert listed == [existing]
    assert refreshed.next_run_at > NOW


@pytest.mark.asyncio
async def test_create_recurring_validates_schedule_expr(recurring_service):
    invalid_inputs = [
        (ScheduleType.CRON, object()),
        (ScheduleType.CRON, ""),
        (ScheduleType.CRON, "not a cron"),
        (ScheduleType.RRULE, object()),
        (ScheduleType.RRULE, ""),
        (ScheduleType.RRULE, "not an rrule"),
    ]

    for schedule_type, schedule_expr in invalid_inputs:
        with pytest.raises(ValidationError):
            await recurring_service.create_recurring(
                "send digest",
                schedule_type,
                schedule_expr,
                "UTC",
                NOW,
            )


@pytest.mark.asyncio
async def test_create_recurring_rejects_dtstart_only_rrule(recurring_service):
    with pytest.raises(ValidationError, match="RRULE"):
        await recurring_service.create_recurring(
            "send digest",
            ScheduleType.RRULE,
            "DTSTART:20250101T000000",
            "UTC",
            NOW,
        )


@pytest.mark.asyncio
async def test_cancel_with_pending_occurrences_is_atomic(recurring_service, db_pool):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )
    occurrence = await recurring_service.job_repo.create_job(
        "pending occurrence",
        FIVE_AFTER,
        recurring_job_id=recurring.id,
    )

    await recurring_service.cancel(recurring.id, cancel_pending_occurrences=True)

    async with db_pool.acquire() as conn:
        recurring_status = await conn.fetchval(
            "SELECT status FROM recurring_jobs WHERE id = $1;",
            recurring.id,
        )
        occurrence_status = await conn.fetchval(
            "SELECT status FROM jobs WHERE id = $1;",
            occurrence.id,
        )

    assert recurring_status == "cancelled"
    assert occurrence_status == "cancelled"


@pytest.mark.asyncio
async def test_cancel_with_pending_occurrences_emits_job_cancelled_events(app_services):
    recurring = await app_services.recurring.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )
    occurrence = await app_services.recurring.job_repo.create_job(
        "pending occurrence",
        FIVE_AFTER,
        recurring_job_id=recurring.id,
    )

    await app_services.recurring.cancel(recurring.id, cancel_pending_occurrences=True)
    events = await app_services.events.list_for_job(occurrence.id)

    assert [event.event_type for event in events] == ["task.cancelled"]
    assert events[0].payload["reason"] == "recurring job cancelled"
    assert events[0].recurring_job_id == recurring.id


@pytest.mark.asyncio
async def test_latest_only_misfire_materializes_one_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    occurrences = await recurring_service.materialize_due(ONE_HOUR)
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(occurrences) == 1
    assert occurrences[0].scheduled_at == ONE_HOUR
    assert occurrences[0].idempotency_key == "recurring:1:2025-01-01T01:00:00Z"
    assert occurrences[0].recurring_job_id == recurring.id
    assert refreshed.next_run_at == ONE_HOUR_FIVE
    assert listed == occurrences


@pytest.mark.asyncio
async def test_latest_only_cron_uses_due_slot_when_now_has_seconds(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send digest",
        ScheduleType.CRON,
        "*/5 * * * *",
        "UTC",
        NOW,
    )

    occurrences = await recurring_service.materialize_due(parse_datetime_to_utc("2025-01-01T01:00:30Z"))
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)

    assert len(occurrences) == 1
    assert occurrences[0].scheduled_at == ONE_HOUR
    assert occurrences[0].idempotency_key == "recurring:1:2025-01-01T01:00:00Z"
    assert refreshed.next_run_at == ONE_HOUR_FIVE


@pytest.mark.asyncio
async def test_latest_only_rrule_materializes_latest_due_occurrence(recurring_service):
    recurring = await recurring_service.create_recurring(
        "send hourly digest",
        ScheduleType.RRULE,
        "FREQ=HOURLY;COUNT=5",
        "UTC",
        NOW,
        overlap_policy="allow",
    )

    occurrences = await recurring_service.materialize_due(parse_datetime_to_utc("2025-01-01T03:30:00Z"))
    refreshed = await recurring_service.recurring_repo.get_recurring_job(recurring.id)
    listed = await recurring_service.recurring_repo.list_occurrences(recurring.id)

    assert len(occurrences) == 1
    assert occurrences[0].scheduled_at == parse_datetime_to_utc("2025-01-01T03:00:00Z")
    assert occurrences[0].idempotency_key == "recurring:1:2025-01-01T03:00:00Z"
    assert refreshed.next_run_at == parse_datetime_to_utc("2025-01-01T04:00:00Z")
    assert listed == occurrences

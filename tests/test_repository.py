import asyncio
from datetime import timedelta

import pytest

from app.errors import ValidationError
from app.models import JobStatus
from app.time_utils import parse_datetime_to_utc


DUE_AT = parse_datetime_to_utc("2025-01-01T00:00:00Z")
FUTURE_AT = parse_datetime_to_utc("2099-01-01T00:00:00Z")


@pytest.mark.asyncio
async def test_db_schema_initializes(db_pool):
    async with db_pool.acquire() as conn:
        result = await conn.fetchval(
            "select exists (select 1 from information_schema.tables where table_name = 'jobs')"
        )
    assert result is True


@pytest.mark.asyncio
async def test_create_job_returns_id_1_on_clean_db(job_repo):
    job = await job_repo.create_job("send report", DUE_AT)

    assert job.id == 1
    assert job.description == "send report"
    assert job.status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_create_job_with_same_idempotency_key_returns_existing(job_repo):
    first = await job_repo.create_job("send report", DUE_AT, idempotency_key="request-1")
    second = await job_repo.create_job("different report", DUE_AT, idempotency_key="request-1")

    assert second == first


@pytest.mark.asyncio
async def test_create_job_trims_idempotency_key(job_repo):
    first = await job_repo.create_job("send report", DUE_AT, idempotency_key=" request-1 ")
    second = await job_repo.create_job("different report", DUE_AT, idempotency_key="request-1")

    assert first.idempotency_key == "request-1"
    assert second == first


@pytest.mark.asyncio
async def test_create_job_rejects_recurring_idempotency_key_for_one_off_job(job_repo):
    with pytest.raises(ValidationError, match="recurring"):
        await job_repo.create_job(
            "send report",
            DUE_AT,
            idempotency_key="recurring:1:2025-01-01T00:00:00Z",
        )


@pytest.mark.asyncio
async def test_concurrent_create_with_same_idempotency_key_returns_same_job(job_repo):
    jobs = await asyncio.gather(
        *[
            job_repo.create_job(
                f"send report {index}",
                DUE_AT,
                idempotency_key="concurrent-request-1",
            )
            for index in range(10)
        ]
    )

    assert {job.id for job in jobs} == {jobs[0].id}
    assert len(await job_repo.list_jobs()) == 1


@pytest.mark.asyncio
async def test_create_job_validation_failures(job_repo):
    invalid_inputs = [
        {"description": "", "scheduled_at": DUE_AT},
        {"description": "x" * 2001, "scheduled_at": DUE_AT},
        {"description": "valid", "scheduled_at": object()},
        {"description": "valid", "scheduled_at": DUE_AT, "status": "bogus"},
        {"description": "valid", "scheduled_at": DUE_AT, "max_attempts": 0},
        {"description": "valid", "scheduled_at": DUE_AT, "max_attempts": "three"},
        {"description": "valid", "scheduled_at": DUE_AT, "idempotency_key": ""},
        {"description": "valid", "scheduled_at": DUE_AT, "idempotency_key": "   "},
        {"description": "valid", "scheduled_at": DUE_AT, "idempotency_key": object()},
        {"description": "valid", "scheduled_at": DUE_AT, "idempotency_key": "x" * 129},
        {"description": "valid", "scheduled_at": DUE_AT, "recurring_job_id": 0},
        {"description": "valid", "scheduled_at": DUE_AT, "recurring_job_id": -1},
        {"description": "valid", "scheduled_at": DUE_AT, "recurring_job_id": "1"},
        {"description": "valid", "scheduled_at": DUE_AT, "recurring_job_id": True},
        {"description": "valid", "scheduled_at": DUE_AT, "recurring_job_id": 999},
    ]

    for kwargs in invalid_inputs:
        with pytest.raises(ValidationError):
            await job_repo.create_job(**kwargs)


@pytest.mark.asyncio
async def test_create_job_allows_none_and_existing_recurring_job(job_repo, db_pool):
    async with db_pool.acquire() as conn:
        recurring_id = await conn.fetchval(
            """
            INSERT INTO recurring_jobs (
              description,
              schedule_type,
              schedule_expr,
              timezone,
              next_run_at,
              status,
              misfire_policy,
              overlap_policy,
              created_at,
              updated_at
            )
            VALUES (
              'daily report',
              'cron',
              '0 0 * * *',
              'UTC',
              $1,
              'active',
              'skip',
              'skip',
              $1,
              $1
            )
            RETURNING id;
            """,
            DUE_AT,
        )

    without_recurring = await job_repo.create_job("one-off", DUE_AT)
    with_recurring = await job_repo.create_job(
        "recurring occurrence",
        DUE_AT,
        recurring_job_id=recurring_id,
    )

    assert without_recurring.recurring_job_id is None
    assert with_recurring.recurring_job_id == recurring_id


@pytest.mark.asyncio
async def test_create_job_uses_conn_for_recurring_validation_when_provided():
    from app.repository import JobRepository

    class FailingPool:
        async def fetchval(self, *args, **kwargs):
            raise AssertionError("pool fetchval should not be used when conn is provided")

    class RecordingConn:
        def __init__(self):
            self.fetchval_called = False

        async def fetchval(self, *args, **kwargs):
            self.fetchval_called = True
            return True

        async def fetchrow(self, *args, **kwargs):
            return {
                "id": 1,
                "description": "recurring occurrence",
                "scheduled_at": DUE_AT,
                "bucket_start": DUE_AT,
                "status": "pending",
                "attempts": 0,
                "max_attempts": 3,
                "created_at": DUE_AT,
                "updated_at": DUE_AT,
                "idempotency_key": None,
                "recurring_job_id": 1,
                "result": None,
                "error": None,
                "cancel_requested": False,
                "locked_by": None,
                "lease_expires_at": None,
                "enqueued_at": None,
                "started_at": None,
                "completed_at": None,
                "cancelled_at": None,
            }

    conn = RecordingConn()
    repo = JobRepository(FailingPool())

    job = await repo.create_job(
        "recurring occurrence",
        DUE_AT,
        recurring_job_id=1,
        conn=conn,
    )

    assert conn.fetchval_called is True
    assert job.recurring_job_id == 1


@pytest.mark.asyncio
async def test_create_job_validates_uncommitted_recurring_job_on_provided_conn(job_repo, db_pool):
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            recurring_id = await conn.fetchval(
                """
                INSERT INTO recurring_jobs (
                  description,
                  schedule_type,
                  schedule_expr,
                  timezone,
                  next_run_at,
                  status,
                  misfire_policy,
                  overlap_policy,
                  created_at,
                  updated_at
                )
                VALUES (
                  'daily report',
                  'cron',
                  '0 0 * * *',
                  'UTC',
                  $1,
                  'active',
                  'skip',
                  'skip',
                  $1,
                  $1
                )
                RETURNING id;
                """,
                DUE_AT,
            )

            job = await job_repo.create_job(
                "uncommitted recurring occurrence",
                DUE_AT,
                recurring_job_id=recurring_id,
                conn=conn,
            )

            assert job.recurring_job_id == recurring_id


@pytest.mark.asyncio
async def test_get_job_returns_created_job_and_missing_none(job_repo):
    created = await job_repo.create_job("lookup", DUE_AT)

    assert await job_repo.get_job(created.id) == created
    assert await job_repo.get_job(999) is None


@pytest.mark.asyncio
async def test_list_jobs_is_id_ascending(job_repo):
    third = await job_repo.create_job("third", FUTURE_AT)
    first = await job_repo.create_job("first", DUE_AT)
    second = await job_repo.create_job("second", DUE_AT)

    jobs = await job_repo.list_jobs()

    assert [job.id for job in jobs] == [third.id, first.id, second.id]


@pytest.mark.asyncio
async def test_list_jobs_filters_limit_and_offset_together(job_repo, db_pool):
    async with db_pool.acquire() as conn:
        recurring_id = await conn.fetchval(
            """
            INSERT INTO recurring_jobs (
              description,
              schedule_type,
              schedule_expr,
              timezone,
              next_run_at,
              status,
              misfire_policy,
              overlap_policy,
              created_at,
              updated_at
            )
            VALUES (
              'daily report',
              'cron',
              '0 0 * * *',
              'UTC',
              $1,
              'active',
              'skip',
              'skip',
              $1,
              $1
            )
            RETURNING id;
            """,
            DUE_AT,
        )
        other_recurring_id = await conn.fetchval(
            """
            INSERT INTO recurring_jobs (
              description,
              schedule_type,
              schedule_expr,
              timezone,
              next_run_at,
              status,
              misfire_policy,
              overlap_policy,
              created_at,
              updated_at
            )
            VALUES (
              'weekly report',
              'cron',
              '0 0 * * 0',
              'UTC',
              $1,
              'active',
              'skip',
              'skip',
              $1,
              $1
            )
            RETURNING id;
            """,
            DUE_AT,
        )
    first = await job_repo.create_job("first", DUE_AT, recurring_job_id=recurring_id)
    second = await job_repo.create_job("second", DUE_AT, recurring_job_id=recurring_id)
    third = await job_repo.create_job("third", DUE_AT, recurring_job_id=recurring_id)
    await job_repo.create_job(
        "completed",
        DUE_AT,
        recurring_job_id=recurring_id,
        status=JobStatus.COMPLETED,
    )
    await job_repo.create_job("other recurring", DUE_AT, recurring_job_id=other_recurring_id)

    jobs = await job_repo.list_jobs(
        status=JobStatus.PENDING,
        recurring_job_id=recurring_id,
        limit=2,
        offset=1,
    )

    assert [job.id for job in jobs] == [second.id, third.id]
    assert first.id not in [job.id for job in jobs]


@pytest.mark.asyncio
async def test_cancel_pending_job_sets_cancelled(job_repo):
    job = await job_repo.create_job("cancel me", DUE_AT)

    cancelled = await job_repo.cancel_job(job.id, reason="not needed")

    assert cancelled.status == JobStatus.CANCELLED
    assert cancelled.error == "not needed"
    assert cancelled.cancelled_at is not None


@pytest.mark.asyncio
async def test_cancel_blocked_and_queued_jobs_sets_cancelled(job_repo):
    blocked = await job_repo.create_job("blocked", DUE_AT, status=JobStatus.BLOCKED)
    queued = await job_repo.create_job("queued", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)

    cancelled_blocked = await job_repo.cancel_job(blocked.id, reason="blocked reason")
    cancelled_queued = await job_repo.cancel_job(queued.id, reason="queued reason")

    assert cancelled_blocked.status == JobStatus.CANCELLED
    assert cancelled_blocked.error == "blocked reason"
    assert cancelled_queued.status == JobStatus.CANCELLED
    assert cancelled_queued.error == "queued reason"


@pytest.mark.asyncio
async def test_cancel_running_job_requests_cancel_without_terminal_mutation(job_repo):
    job = await job_repo.create_job("running", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    cancelled = await job_repo.cancel_job(running.id, reason="stop soon")

    assert cancelled.status == JobStatus.RUNNING
    assert cancelled.cancel_requested is True
    assert cancelled.error == "stop soon"
    assert cancelled.cancelled_at is None


@pytest.mark.asyncio
async def test_cancel_completed_job_does_not_mutate_terminal_state(job_repo):
    completed = await job_repo.create_job("already done", DUE_AT, status=JobStatus.COMPLETED)

    cancelled = await job_repo.cancel_job(completed.id, reason="too late")

    assert cancelled == completed


@pytest.mark.asyncio
async def test_cancel_job_with_change_reports_only_real_transition(job_repo):
    pending = await job_repo.create_job("cancel once", DUE_AT)

    first_cancel, first_changed = await job_repo.cancel_job_with_change(pending.id)
    second_cancel, second_changed = await job_repo.cancel_job_with_change(pending.id)

    assert first_cancel.status == JobStatus.CANCELLED
    assert first_changed is True
    assert second_cancel.status == JobStatus.CANCELLED
    assert second_changed is False


@pytest.mark.asyncio
async def test_running_cancel_request_with_change_reports_only_first_request(job_repo):
    job = await job_repo.create_job("running", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    first_cancel, first_changed = await job_repo.cancel_job_with_change(running.id)
    second_cancel, second_changed = await job_repo.cancel_job_with_change(running.id)

    assert first_cancel.status == JobStatus.RUNNING
    assert first_cancel.cancel_requested is True
    assert first_changed is True
    assert second_cancel.status == JobStatus.RUNNING
    assert second_cancel.cancel_requested is True
    assert second_changed is False


@pytest.mark.asyncio
async def test_claim_due_jobs_moves_pending_to_queued(job_repo):
    due = await job_repo.create_job("ready", DUE_AT)

    claimed = await job_repo.claim_due_jobs(DUE_AT)

    assert [job.id for job in claimed] == [due.id]
    assert claimed[0].status == JobStatus.QUEUED
    assert claimed[0].enqueued_at == DUE_AT


@pytest.mark.asyncio
async def test_future_job_is_not_claimed(job_repo):
    await job_repo.create_job("later", FUTURE_AT)

    claimed = await job_repo.claim_due_jobs(DUE_AT)

    assert claimed == []


@pytest.mark.asyncio
async def test_concurrent_claim_does_not_double_claim_due_jobs(job_repo):
    created = [
        await job_repo.create_job(f"job {index}", DUE_AT)
        for index in range(20)
    ]

    claimed_batches = await asyncio.gather(
        *[job_repo.claim_due_jobs(DUE_AT, limit=5) for _ in range(4)]
    )
    claimed_ids = [job.id for batch in claimed_batches for job in batch]

    assert sorted(claimed_ids) == [job.id for job in created]
    assert len(claimed_ids) == len(set(claimed_ids))


@pytest.mark.asyncio
async def test_start_job_only_starts_queued_jobs(job_repo):
    queued = await job_repo.create_job("ready", DUE_AT)
    pending = await job_repo.create_job("not queued", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT, limit=1)

    started = await job_repo.start_job(queued.id, worker_id="worker-1", lease_seconds=30)
    pending_start = await job_repo.start_job(pending.id, worker_id="worker-1", lease_seconds=30)

    assert started is not None
    assert started.id == queued.id
    assert started.status == JobStatus.RUNNING
    assert started.locked_by == "worker-1"
    assert started.lease_expires_at is not None
    assert pending_start is None


@pytest.mark.asyncio
async def test_invalid_transitions_do_not_mutate_jobs(job_repo):
    pending = await job_repo.create_job("pending", DUE_AT)
    queued = await job_repo.create_job("queued", DUE_AT, status=JobStatus.QUEUED)

    assert await job_repo.start_job(pending.id, worker_id="worker-1", lease_seconds=30) is None
    complete_queued = await job_repo.complete_job(queued.id, result="not done")

    assert await job_repo.get_job(pending.id) == pending
    assert complete_queued.status == JobStatus.QUEUED
    assert complete_queued.result is None
    assert await job_repo.get_job(queued.id) == complete_queued


@pytest.mark.asyncio
async def test_complete_job_marks_running_job_completed(job_repo):
    job = await job_repo.create_job("ready", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    completed = await job_repo.complete_job(running.id, result="ok")

    assert completed.status == JobStatus.COMPLETED
    assert completed.result == "ok"
    assert completed.completed_at is not None
    assert completed.locked_by is None
    assert completed.lease_expires_at is None


@pytest.mark.asyncio
async def test_complete_job_with_change_reports_only_running_transition(job_repo):
    job = await job_repo.create_job("ready", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    completed, changed = await job_repo.complete_job_with_change(running.id, result="ok")
    repeated, repeated_changed = await job_repo.complete_job_with_change(running.id, result="again")

    assert completed.status == JobStatus.COMPLETED
    assert changed is True
    assert repeated.status == JobStatus.COMPLETED
    assert repeated_changed is False


@pytest.mark.asyncio
async def test_fail_or_retry_requeues_until_max_attempts(job_repo):
    job = await job_repo.create_job("flaky", DUE_AT, max_attempts=2)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    retry = await job_repo.fail_or_retry_job(running.id, error="temporary")

    assert retry.status == JobStatus.PENDING
    assert retry.attempts == 1
    assert retry.error == "temporary"
    assert retry.locked_by is None
    assert retry.lease_expires_at is None

    await job_repo.claim_due_jobs(DUE_AT)
    rerun = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)
    failed = await job_repo.fail_or_retry_job(rerun.id, error="permanent")

    assert failed.status == JobStatus.FAILED
    assert failed.attempts == 2
    assert failed.error == "permanent"
    assert failed.locked_by is None
    assert failed.lease_expires_at is None


@pytest.mark.asyncio
async def test_fail_or_retry_job_with_change_reports_only_running_transition(job_repo):
    job = await job_repo.create_job("flaky", DUE_AT, max_attempts=1)
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job.id, worker_id="worker-1", lease_seconds=30)

    failed, changed = await job_repo.fail_or_retry_job_with_change(running.id, error="boom")
    repeated, repeated_changed = await job_repo.fail_or_retry_job_with_change(running.id, error="again")

    assert failed.status == JobStatus.FAILED
    assert changed is True
    assert repeated.status == JobStatus.FAILED
    assert repeated_changed is False


@pytest.mark.asyncio
async def test_reset_expired_inflight_jobs_on_startup(job_repo):
    queued = await job_repo.create_job("queued", DUE_AT)
    running = await job_repo.create_job("running", DUE_AT)
    pending = await job_repo.create_job("pending", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT, limit=2)
    await job_repo.start_job(running.id, worker_id="worker-1", lease_seconds=30)

    reset_count = await job_repo.reset_inflight_jobs_on_startup()

    assert reset_count == 2
    assert (await job_repo.get_job(queued.id)).status == JobStatus.PENDING
    reset_running = await job_repo.get_job(running.id)
    assert reset_running.status == JobStatus.PENDING
    assert reset_running.locked_by is None
    assert reset_running.lease_expires_at is None
    assert (await job_repo.get_job(pending.id)).status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_reset_expired_inflight_jobs_resets_only_expired_queued_and_running(
    db_pool,
    job_repo,
):
    old_queued = await job_repo.create_job("old queued", DUE_AT)
    fresh_queued = await job_repo.create_job("fresh queued", DUE_AT)
    expired_running = await job_repo.create_job("expired running", DUE_AT)
    fresh_running = await job_repo.create_job("fresh running", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT, limit=4)
    await job_repo.start_job(expired_running.id, worker_id="worker-1", lease_seconds=30)
    await job_repo.start_job(fresh_running.id, worker_id="worker-1", lease_seconds=30)
    now = DUE_AT + timedelta(minutes=5)

    await db_pool.execute(
        """
        UPDATE jobs
        SET enqueued_at = CASE
              WHEN id = $1 THEN $5
              WHEN id = $2 THEN $6
              ELSE enqueued_at
            END,
            lease_expires_at = CASE
              WHEN id = $3 THEN $7
              WHEN id = $4 THEN $8
              ELSE lease_expires_at
            END
        WHERE id = ANY($9::bigint[]);
        """,
        old_queued.id,
        fresh_queued.id,
        expired_running.id,
        fresh_running.id,
        now - timedelta(seconds=31),
        now - timedelta(seconds=5),
        now - timedelta(seconds=1),
        now + timedelta(seconds=30),
        [old_queued.id, fresh_queued.id, expired_running.id, fresh_running.id],
    )

    reset_count = await job_repo.reset_expired_inflight_jobs(now, recovery_seconds=30)

    assert reset_count == 2
    assert (await job_repo.get_job(old_queued.id)).status == JobStatus.PENDING
    assert (await job_repo.get_job(fresh_queued.id)).status == JobStatus.QUEUED
    reset_running = await job_repo.get_job(expired_running.id)
    assert reset_running.status == JobStatus.PENDING
    assert reset_running.locked_by is None
    assert reset_running.lease_expires_at is None
    assert (await job_repo.get_job(fresh_running.id)).status == JobStatus.RUNNING

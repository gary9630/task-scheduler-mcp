import pytest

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
async def test_list_jobs_is_id_ascending(job_repo):
    third = await job_repo.create_job("third", FUTURE_AT)
    first = await job_repo.create_job("first", DUE_AT)
    second = await job_repo.create_job("second", DUE_AT)

    jobs = await job_repo.list_jobs()

    assert [job.id for job in jobs] == [third.id, first.id, second.id]


@pytest.mark.asyncio
async def test_cancel_pending_job_sets_cancelled(job_repo):
    job = await job_repo.create_job("cancel me", DUE_AT)

    cancelled = await job_repo.cancel_job(job.id, reason="not needed")

    assert cancelled.status == JobStatus.CANCELLED
    assert cancelled.error == "not needed"
    assert cancelled.cancelled_at is not None


@pytest.mark.asyncio
async def test_cancel_completed_job_does_not_mutate_terminal_state(job_repo):
    completed = await job_repo.create_job("already done", DUE_AT, status=JobStatus.COMPLETED)

    cancelled = await job_repo.cancel_job(completed.id, reason="too late")

    assert cancelled == completed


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

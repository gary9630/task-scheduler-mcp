import asyncio
from datetime import timedelta

import pytest

from app.executor import DemoExecutor
from app.models import JobStatus, ScheduleType
from app.queueing import create_job_queue
from app.time_utils import utcnow
from app.watcher import watcher_loop
from app.worker import worker_loop


WATCH_INTERVAL = 0.05
EXECUTION_DELAY = 0.05
LEASE_SECONDS = 5
TIMEOUT = 5


async def _run_scheduler(services):
    queue = create_job_queue()
    stop_event = asyncio.Event()
    executor = DemoExecutor(EXECUTION_DELAY)
    tasks = [
        asyncio.create_task(
            watcher_loop(
                services,
                queue,
                interval_seconds=WATCH_INTERVAL,
                batch_size=10,
                stop_event=stop_event,
            )
        ),
        asyncio.create_task(
            worker_loop(
                "test-worker-1",
                services,
                queue,
                executor,
                lease_seconds=LEASE_SECONDS,
                stop_event=stop_event,
            )
        ),
    ]
    return stop_event, tasks


async def _stop_scheduler(stop_event, tasks):
    stop_event.set()
    try:
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=1)
    except asyncio.TimeoutError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _run_worker_until_queue_drained(services, queue, executor):
    stop_event = asyncio.Event()
    task = asyncio.create_task(
        worker_loop(
            "test-worker-1",
            services,
            queue,
            executor,
            lease_seconds=LEASE_SECONDS,
            stop_event=stop_event,
        )
    )
    try:
        await asyncio.wait_for(queue.join(), timeout=TIMEOUT)
    finally:
        await _stop_scheduler(stop_event, [task])


async def _wait_for_job_status(services, job_id: int, status: JobStatus):
    deadline = asyncio.get_running_loop().time() + TIMEOUT
    last_job = None
    while asyncio.get_running_loop().time() < deadline:
        last_job = await services.tasks.get_task(job_id)
        if last_job.status == status:
            return last_job
        await asyncio.sleep(WATCH_INTERVAL)
    raise AssertionError(f"job {job_id} did not reach {status}; last={last_job}")


async def _wait_for_recurring_occurrence_status(services, recurring_job_id: int, status: JobStatus):
    deadline = asyncio.get_running_loop().time() + TIMEOUT
    last_occurrences = []
    while asyncio.get_running_loop().time() < deadline:
        last_occurrences = await services.recurring.recurring_repo.list_occurrences(recurring_job_id)
        for occurrence in last_occurrences:
            if occurrence.status == status:
                return occurrence
        await asyncio.sleep(WATCH_INTERVAL)
    raise AssertionError(
        f"recurring job {recurring_job_id} had no occurrence with {status}; "
        f"last={last_occurrences}"
    )


@pytest.mark.asyncio
async def test_watcher_recovers_expired_inflight_jobs_before_claiming(app_services, db_pool):
    queued = await app_services.tasks.create_task("queued", utcnow() - timedelta(minutes=1))
    running = await app_services.tasks.create_task("running", utcnow() - timedelta(minutes=1))
    await app_services.tasks.claim_due_jobs(utcnow(), limit=2)
    await app_services.tasks.start_job(running.id, worker_id="worker-1", lease_seconds=LEASE_SECONDS)
    expired_at = utcnow() - timedelta(seconds=LEASE_SECONDS + 5)
    await db_pool.execute(
        """
        UPDATE jobs
        SET enqueued_at = CASE WHEN id = $1 THEN $3 ELSE enqueued_at END,
            lease_expires_at = CASE WHEN id = $2 THEN $3 ELSE lease_expires_at END
        WHERE id = ANY($4::bigint[]);
        """,
        queued.id,
        running.id,
        expired_at,
        [queued.id, running.id],
    )
    queue = create_job_queue()
    stop_event = asyncio.Event()
    watcher = asyncio.create_task(
        watcher_loop(
            app_services,
            queue,
            interval_seconds=WATCH_INTERVAL,
            batch_size=10,
            stop_event=stop_event,
            recovery_seconds=LEASE_SECONDS,
        )
    )

    try:
        recovered_ids = {
            await asyncio.wait_for(queue.get(), timeout=TIMEOUT),
            await asyncio.wait_for(queue.get(), timeout=TIMEOUT),
        }
    finally:
        await _stop_scheduler(stop_event, [watcher])

    assert recovered_ids == {queued.id, running.id}
    assert (await app_services.tasks.get_task(queued.id)).status == JobStatus.QUEUED
    assert (await app_services.tasks.get_task(running.id)).status == JobStatus.QUEUED


@pytest.mark.asyncio
async def test_watcher_recovers_satisfied_blocked_dependencies(app_services):
    parent = await app_services.tasks.create_task("parent", utcnow() - timedelta(minutes=1))
    child = await app_services.tasks.create_task(
        "child",
        utcnow() - timedelta(minutes=1),
        depends_on=[parent.id],
    )
    await app_services.tasks.claim_due_jobs(utcnow(), limit=1)
    running_parent = await app_services.tasks.start_job(
        parent.id,
        worker_id="worker-1",
        lease_seconds=LEASE_SECONDS,
    )
    await app_services.tasks.job_repo.complete_job(running_parent.id, result="ok")
    assert (await app_services.tasks.get_task(child.id)).status == JobStatus.BLOCKED

    queue = create_job_queue()
    stop_event = asyncio.Event()
    watcher = asyncio.create_task(
        watcher_loop(
            app_services,
            queue,
            interval_seconds=WATCH_INTERVAL,
            batch_size=10,
            stop_event=stop_event,
            recovery_seconds=LEASE_SECONDS,
        )
    )

    try:
        recovered_id = await asyncio.wait_for(queue.get(), timeout=TIMEOUT)
    finally:
        await _stop_scheduler(stop_event, [watcher])

    assert recovered_id == child.id
    assert (await app_services.tasks.get_task(child.id)).status == JobStatus.QUEUED


@pytest.mark.asyncio
async def test_past_job_completes_with_watcher_and_worker(app_services):
    job = await app_services.tasks.create_task("past job", utcnow() - timedelta(seconds=1))
    stop_event, tasks = await _run_scheduler(app_services)

    try:
        completed = await _wait_for_job_status(app_services, job.id, JobStatus.COMPLETED)
    finally:
        await _stop_scheduler(stop_event, tasks)

    assert completed.result == "Demo executor completed successfully."
    assert completed.completed_at is not None


@pytest.mark.asyncio
async def test_future_job_does_not_complete_early(app_services):
    job = await app_services.tasks.create_task("future job", utcnow() + timedelta(minutes=5))
    stop_event, tasks = await _run_scheduler(app_services)

    try:
        await asyncio.sleep(0.25)
        refreshed = await app_services.tasks.get_task(job.id)
    finally:
        await _stop_scheduler(stop_event, tasks)

    assert refreshed.status == JobStatus.PENDING
    assert refreshed.result is None
    assert refreshed.started_at is None


@pytest.mark.asyncio
async def test_cancelled_future_job_is_not_executed(app_services):
    job = await app_services.tasks.create_task("cancelled future job", utcnow() + timedelta(minutes=5))
    cancelled = await app_services.tasks.cancel_task(job.id, reason="not needed")
    stop_event, tasks = await _run_scheduler(app_services)

    try:
        await asyncio.sleep(0.25)
        refreshed = await app_services.tasks.get_task(job.id)
    finally:
        await _stop_scheduler(stop_event, tasks)

    assert cancelled.status == JobStatus.CANCELLED
    assert refreshed.status == JobStatus.CANCELLED
    assert refreshed.result is None
    assert refreshed.started_at is None


@pytest.mark.asyncio
async def test_running_cancelled_job_is_finalized_when_executor_raises(app_services):
    class CancellingFailingExecutor:
        async def execute(self, job, job_repo):
            await app_services.tasks.cancel_task(job.id, reason="stop during execution")
            raise RuntimeError("executor stopped after cancellation")

    job = await app_services.tasks.create_task(
        "cancelled running job",
        utcnow() - timedelta(seconds=1),
    )
    claimed = await app_services.tasks.claim_due_jobs(utcnow(), limit=1)
    queue = create_job_queue()
    await queue.put(claimed[0].id)

    await _run_worker_until_queue_drained(app_services, queue, CancellingFailingExecutor())
    refreshed = await app_services.tasks.get_task(job.id)

    assert refreshed.status == JobStatus.CANCELLED
    assert refreshed.result == "executor stopped after cancellation"
    assert refreshed.cancel_requested is True
    assert refreshed.cancelled_at is not None


@pytest.mark.asyncio
async def test_recurring_series_materializes_and_occurrence_completes(app_services):
    recurring = await app_services.recurring.create_recurring(
        "recurring job",
        ScheduleType.CRON,
        "* * * * *",
        "UTC",
        utcnow() - timedelta(minutes=2),
        overlap_policy="allow",
    )
    stop_event, tasks = await _run_scheduler(app_services)

    try:
        occurrence = await _wait_for_recurring_occurrence_status(
            app_services,
            recurring.id,
            JobStatus.COMPLETED,
        )
    finally:
        await _stop_scheduler(stop_event, tasks)

    assert occurrence.recurring_job_id == recurring.id
    assert occurrence.result == "Demo executor completed successfully."


@pytest.mark.asyncio
async def test_dependency_child_waits_then_runs(app_services):
    parent = await app_services.tasks.create_task("parent job", utcnow() - timedelta(seconds=1))
    child = await app_services.tasks.create_task(
        "child job",
        utcnow() - timedelta(seconds=1),
        depends_on=[parent.id],
    )
    blocked_child = await app_services.tasks.get_task(child.id)
    stop_event, tasks = await _run_scheduler(app_services)

    try:
        completed_parent = await _wait_for_job_status(app_services, parent.id, JobStatus.COMPLETED)
        completed_child = await _wait_for_job_status(app_services, child.id, JobStatus.COMPLETED)
    finally:
        await _stop_scheduler(stop_event, tasks)

    assert blocked_child.status == JobStatus.BLOCKED
    assert completed_parent.completed_at is not None
    assert completed_child.completed_at is not None
    assert completed_child.completed_at >= completed_parent.completed_at

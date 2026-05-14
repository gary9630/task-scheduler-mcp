import asyncio

import pytest

from app.errors import ValidationError
from app.models import JobStatus, TriggerStatus
from app.time_utils import parse_datetime_to_utc


DUE_AT = parse_datetime_to_utc("2025-01-01T00:00:00Z")
FUTURE_AT = parse_datetime_to_utc("2025-01-01T00:05:00Z")


async def _finish_as_completed(job_repo, job_id: int):
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job_id, worker_id="worker-1", lease_seconds=30)
    return await job_repo.complete_job(running.id, result="ok")


async def _finish_as_failed(job_repo, job_id: int):
    await job_repo.claim_due_jobs(DUE_AT)
    running = await job_repo.start_job(job_id, worker_id="worker-1", lease_seconds=30)
    return await job_repo.fail_or_retry_job(running.id, error="boom")


@pytest.mark.asyncio
async def test_create_dependency_blocks_child(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)

    dependency = await dependency_service.create_dependency(parent.id, child.id)
    refreshed_child = await job_repo.get_job(child.id)
    claimed = await job_repo.claim_due_jobs(DUE_AT)

    assert dependency.parent_job_id == parent.id
    assert dependency.child_job_id == child.id
    assert dependency.trigger_status == TriggerStatus.COMPLETED
    assert refreshed_child.status == JobStatus.BLOCKED
    assert [job.id for job in claimed] == [parent.id]


@pytest.mark.asyncio
async def test_dependency_cycle_is_rejected(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)

    await dependency_service.create_dependency(parent.id, child.id)

    with pytest.raises(ValidationError, match="cycle"):
        await dependency_service.create_dependency(child.id, parent.id)


@pytest.mark.asyncio
async def test_concurrent_reverse_dependencies_do_not_create_cycle(job_repo, dependency_service):
    first = await job_repo.create_job("first", DUE_AT)
    second = await job_repo.create_job("second", DUE_AT)

    results = await asyncio.gather(
        dependency_service.create_dependency(first.id, second.id),
        dependency_service.create_dependency(second.id, first.id),
        return_exceptions=True,
    )
    dependencies = await dependency_service.list_dependencies(first.id)

    assert len(dependencies) == 1
    assert any(isinstance(result, ValidationError) for result in results)


@pytest.mark.asyncio
async def test_create_dependency_rejects_unsatisfied_running_child(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    running_child = await job_repo.start_job(child.id, worker_id="worker-1", lease_seconds=30)

    with pytest.raises(ValidationError, match="running job"):
        await dependency_service.create_dependency(parent.id, child.id)

    refreshed_child = await job_repo.get_job(child.id)
    dependencies = await dependency_service.list_dependencies(child.id)

    assert dependencies == []
    assert refreshed_child.status == JobStatus.RUNNING
    assert refreshed_child.locked_by == running_child.locked_by
    assert refreshed_child.lease_expires_at == running_child.lease_expires_at
    assert refreshed_child.started_at == running_child.started_at


@pytest.mark.asyncio
async def test_create_dependency_blocks_queued_child(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)

    dependency = await dependency_service.create_dependency(parent.id, child.id)
    refreshed_child = await job_repo.get_job(child.id)

    assert dependency.child_job_id == child.id
    assert refreshed_child.status == JobStatus.BLOCKED
    assert refreshed_child.enqueued_at is None


@pytest.mark.asyncio
async def test_create_task_with_depends_on_is_blocked_before_dependency_edges(
    app_services,
    job_repo,
    monkeypatch,
):
    parent = await app_services.tasks.create_task("parent", DUE_AT)
    original_create_dependencies = app_services.dependencies.create_dependencies
    observed = {}

    async def create_dependencies_with_claim(parent_job_ids, child_job_id, trigger_status="completed"):
        observed["child_before_edge"] = await job_repo.get_job(child_job_id)
        observed["claimed_ids"] = [
            job.id for job in await app_services.tasks.claim_due_jobs(DUE_AT, limit=10)
        ]
        return await original_create_dependencies(parent_job_ids, child_job_id, trigger_status)

    monkeypatch.setattr(
        app_services.dependencies,
        "create_dependencies",
        create_dependencies_with_claim,
    )

    child = await app_services.tasks.create_task("child", DUE_AT, depends_on=[parent.id])

    assert observed["child_before_edge"].status == JobStatus.BLOCKED
    assert child.id not in observed["claimed_ids"]


@pytest.mark.asyncio
async def test_create_task_with_multi_parent_depends_on_is_never_claimable_between_edges(
    app_services,
    job_repo,
    monkeypatch,
):
    completed_parent = await app_services.tasks.create_task("completed parent", DUE_AT)
    pending_parent = await app_services.tasks.create_task("pending parent", FUTURE_AT)
    await _finish_as_completed(job_repo, completed_parent.id)
    observed = {}

    original_create_dependency = app_services.dependencies.create_dependency

    async def create_dependency_with_claim(parent_job_id, child_job_id, trigger_status="completed"):
        dependency = await original_create_dependency(parent_job_id, child_job_id, trigger_status)
        observed["single_edge_claimed_ids"] = [
            job.id for job in await app_services.tasks.claim_due_jobs(DUE_AT, limit=10)
        ]
        return dependency

    monkeypatch.setattr(
        app_services.dependencies,
        "create_dependency",
        create_dependency_with_claim,
    )

    original_repo_create_dependency = app_services.dependencies.dependency_repo.create_dependency
    inserted_edge_count = 0

    async def create_dependency_with_mid_batch_claim(
        parent_job_id,
        child_job_id,
        trigger_status,
        conn=None,
    ):
        nonlocal inserted_edge_count
        dependency = await original_repo_create_dependency(
            parent_job_id,
            child_job_id,
            trigger_status,
            conn=conn,
        )
        inserted_edge_count += 1
        if inserted_edge_count == 1:
            observed["batch_edge_claimed_ids"] = [
                job.id for job in await app_services.tasks.claim_due_jobs(DUE_AT, limit=10)
            ]
        return dependency

    monkeypatch.setattr(
        app_services.dependencies.dependency_repo,
        "create_dependency",
        create_dependency_with_mid_batch_claim,
    )

    child = await app_services.tasks.create_task(
        "child",
        DUE_AT,
        depends_on=[completed_parent.id, pending_parent.id],
    )

    assert "batch_edge_claimed_ids" in observed
    assert child.id not in observed["batch_edge_claimed_ids"]
    assert child.id not in observed.get("single_edge_claimed_ids", [])
    assert child.status == JobStatus.BLOCKED

    await job_repo.claim_due_jobs(FUTURE_AT)
    pending_running = await job_repo.start_job(
        pending_parent.id,
        worker_id="worker-1",
        lease_seconds=30,
    )
    await job_repo.complete_job(pending_running.id, result="ok")
    await app_services.dependencies.unblock_satisfied_children(pending_parent.id)

    refreshed_child = await job_repo.get_job(child.id)
    assert refreshed_child.status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_claim_skips_child_locked_for_dependency_creation(db_pool, job_repo):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)

    async with db_pool.acquire() as conn:
        async with conn.transaction():
            locked_child = await job_repo.get_job_for_update(child.id, conn=conn)
            claimed = await job_repo.claim_due_jobs(DUE_AT)

            assert locked_child.id == child.id
            assert locked_child.status == JobStatus.PENDING
            assert [job.id for job in claimed] == [parent.id]


@pytest.mark.asyncio
async def test_claim_skips_erroneously_pending_child_with_unsatisfied_dependency(
    db_pool,
    job_repo,
    dependency_service,
):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await dependency_service.create_dependency(parent.id, child.id)
    await db_pool.execute("UPDATE jobs SET status = 'pending' WHERE id = $1;", child.id)

    claimed = await job_repo.claim_due_jobs(DUE_AT)

    assert [job.id for job in claimed] == [parent.id]
    assert (await job_repo.get_job(child.id)).status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_start_job_refuses_queued_child_with_unsatisfied_dependency(
    job_repo,
    dependency_service,
):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT)
    await dependency_service.create_dependency(parent.id, child.id)

    started = await job_repo.start_job(child.id, worker_id="worker-1", lease_seconds=30)

    assert started is None
    assert (await job_repo.get_job(child.id)).status == JobStatus.BLOCKED


@pytest.mark.asyncio
async def test_create_dependency_locks_parent_until_dependency_commits(
    job_repo,
    dependency_service,
    monkeypatch,
):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await job_repo.claim_due_jobs(DUE_AT, limit=1)
    await job_repo.start_job(parent.id, worker_id="worker-1", lease_seconds=30)
    parent_locked = asyncio.Event()
    release_parent = asyncio.Event()
    original_get_job_for_update = job_repo.get_job_for_update

    async def get_job_for_update_with_pause(job_id, conn):
        job = await original_get_job_for_update(job_id, conn)
        if job_id == parent.id:
            parent_locked.set()
            await release_parent.wait()
        return job

    monkeypatch.setattr(job_repo, "get_job_for_update", get_job_for_update_with_pause)
    create_task = asyncio.create_task(dependency_service.create_dependency(parent.id, child.id))

    await asyncio.wait_for(parent_locked.wait(), timeout=1)
    complete_task = asyncio.create_task(job_repo.complete_job(parent.id, result="ok"))
    await asyncio.sleep(0.05)

    assert complete_task.done() is False

    release_parent.set()
    dependency = await asyncio.wait_for(create_task, timeout=1)
    completed = await asyncio.wait_for(complete_task, timeout=1)

    assert dependency.parent_job_id == parent.id
    assert dependency.child_job_id == child.id
    assert completed.status == JobStatus.COMPLETED


@pytest.mark.asyncio
async def test_child_unblocks_when_parent_completed(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await dependency_service.create_dependency(parent.id, child.id)

    await _finish_as_completed(job_repo, parent.id)
    unblocked = await dependency_service.unblock_satisfied_children(parent.id)
    refreshed_child = await job_repo.get_job(child.id)

    assert [job.id for job in unblocked] == [child.id]
    assert refreshed_child.status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_child_stays_blocked_until_all_parents_satisfied(job_repo, dependency_service):
    completed_parent = await job_repo.create_job("completed parent", DUE_AT)
    pending_parent = await job_repo.create_job("pending parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    await dependency_service.create_dependencies(
        [completed_parent.id, pending_parent.id],
        child.id,
    )

    await _finish_as_completed(job_repo, completed_parent.id)
    unblocked = await dependency_service.unblock_satisfied_children(completed_parent.id)
    still_blocked = await job_repo.get_job(child.id)

    assert unblocked == []
    assert still_blocked.status == JobStatus.BLOCKED

    await _finish_as_completed(job_repo, pending_parent.id)
    unblocked = await dependency_service.unblock_satisfied_children(pending_parent.id)
    refreshed_child = await job_repo.get_job(child.id)

    assert [job.id for job in unblocked] == [child.id]
    assert refreshed_child.status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_failed_trigger_unblocks_on_failed_parent(job_repo, dependency_service):
    parent = await job_repo.create_job("parent", DUE_AT, max_attempts=1)
    child = await job_repo.create_job("child", DUE_AT)
    await dependency_service.create_dependency(parent.id, child.id, trigger_status="failed")

    await _finish_as_failed(job_repo, parent.id)
    unblocked = await dependency_service.unblock_satisfied_children(parent.id)
    refreshed_child = await job_repo.get_job(child.id)

    assert [job.id for job in unblocked] == [child.id]
    assert refreshed_child.status == JobStatus.PENDING


@pytest.mark.asyncio
async def test_dependency_list_returns_edges(job_repo, dependency_service):
    first_parent = await job_repo.create_job("first parent", DUE_AT)
    second_parent = await job_repo.create_job("second parent", DUE_AT)
    child = await job_repo.create_job("child", DUE_AT)
    grandchild = await job_repo.create_job("grandchild", DUE_AT)
    first_edge = await dependency_service.create_dependency(first_parent.id, child.id)
    second_edge = await dependency_service.create_dependency(
        second_parent.id,
        child.id,
        trigger_status=TriggerStatus.FAILED,
    )
    child_edge = await dependency_service.create_dependency(child.id, grandchild.id)

    dependencies = await dependency_service.list_dependencies(child.id)

    assert [dependency.id for dependency in dependencies] == [
        first_edge.id,
        second_edge.id,
        child_edge.id,
    ]

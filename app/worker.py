import asyncio
import logging

logger = logging.getLogger(__name__)


async def worker_loop(
    worker_id: str,
    services,
    queue,
    executor,
    lease_seconds: int,
    stop_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            job_id = await asyncio.wait_for(queue.get(), timeout=0.2)
        except asyncio.TimeoutError:
            continue

        try:
            job = await services.tasks.start_job(job_id, worker_id, lease_seconds)
            if job is None:
                continue
            result = await executor.execute(job, services.tasks.job_repo)
            latest = await services.tasks.get_job(job.id)
            if latest and latest.cancel_requested:
                await services.tasks.cancel_running_job(job.id, result)
            else:
                completed = await services.tasks.complete_job(job.id, result)
                await services.dependencies.unblock_satisfied_children(completed.id)
        except Exception as exc:
            logger.exception("worker failed job_id=%s", job_id)
            await services.tasks.fail_or_retry_job(job_id, str(exc))
        finally:
            queue.task_done()

import asyncio
import logging

from app.models import JobStatus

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
                await services.tasks.complete_job(job.id, result)
        except Exception as exc:
            logger.exception("worker failed job_id=%s", job_id)
            latest = await services.tasks.get_job(job_id)
            if latest.status == JobStatus.RUNNING and latest.cancel_requested:
                await services.tasks.cancel_running_job(job_id, str(exc))
            else:
                await services.tasks.fail_or_retry_job(job_id, str(exc))
        finally:
            queue.task_done()

import asyncio
import logging

from app.time_utils import utcnow

logger = logging.getLogger(__name__)


async def watcher_loop(
    services,
    queue,
    interval_seconds: float,
    batch_size: int,
    stop_event: asyncio.Event,
    recovery_seconds: int = 60,
) -> None:
    while not stop_event.is_set():
        now = utcnow()
        try:
            await services.recurring.materialize_due(now, limit=batch_size)
            await services.tasks.reset_expired_inflight_jobs(
                now,
                recovery_seconds=recovery_seconds,
            )
            await services.dependencies.recover_satisfied_dependencies(limit=batch_size)
            due_jobs = await services.tasks.claim_due_jobs(now, limit=batch_size)
            for job in due_jobs:
                await queue.put(job.id)
        except Exception:
            logger.exception("watcher tick failed")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except asyncio.TimeoutError:
            pass

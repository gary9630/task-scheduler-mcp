import asyncio


class DemoExecutor:
    def __init__(self, delay_seconds: float):
        self.delay_seconds = delay_seconds

    async def execute(self, job, job_repo) -> str:
        steps = max(1, int(self.delay_seconds / 0.1))
        sleep_for = self.delay_seconds / steps
        for _ in range(steps):
            latest = await job_repo.get_job(job.id)
            if latest and latest.cancel_requested:
                return "Demo executor cancelled cooperatively."
            await asyncio.sleep(sleep_for)
        return "Demo executor completed successfully."

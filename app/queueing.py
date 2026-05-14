import asyncio


def create_job_queue() -> asyncio.Queue[int]:
    return asyncio.Queue()

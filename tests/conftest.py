import os

import pytest
import pytest_asyncio

from app.db import create_pool, init_schema, reset_schema


@pytest.fixture(scope="session")
def test_database_url() -> str:
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL tests")
    return url


@pytest_asyncio.fixture
async def db_pool(test_database_url):
    pool = await create_pool(test_database_url)
    await init_schema(pool)
    await reset_schema(pool)
    try:
        yield pool
    finally:
        await reset_schema(pool)
        await pool.close()


@pytest_asyncio.fixture
async def job_repo(db_pool):
    from app.repository import JobRepository

    return JobRepository(db_pool)


@pytest_asyncio.fixture
async def recurring_service(db_pool, job_repo):
    from app.repository import RecurringRepository
    from app.services import RecurringService

    return RecurringService(RecurringRepository(db_pool), job_repo)


@pytest_asyncio.fixture
async def dependency_service(db_pool, job_repo):
    from app.repository import DependencyRepository
    from app.services import DependencyService

    return DependencyService(DependencyRepository(db_pool), job_repo)


@pytest_asyncio.fixture
async def app_services(db_pool, job_repo):
    from app.events import EventRepository
    from app.repository import DependencyRepository, RecurringRepository
    from app.services import AppServices, DependencyService, RecurringService, TaskService

    event_repo = EventRepository(db_pool)
    recurring_service = RecurringService(RecurringRepository(db_pool), job_repo, event_repo)
    dependency_service = DependencyService(DependencyRepository(db_pool), job_repo, event_repo)
    task_service = TaskService(job_repo, dependency_service, event_repo)
    return AppServices(
        tasks=task_service,
        recurring=recurring_service,
        dependencies=dependency_service,
        events=event_repo,
    )

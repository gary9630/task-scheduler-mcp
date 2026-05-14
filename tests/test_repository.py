import pytest


@pytest.mark.asyncio
async def test_db_schema_initializes(db_pool):
    async with db_pool.acquire() as conn:
        result = await conn.fetchval(
            "select exists (select 1 from information_schema.tables where table_name = 'jobs')"
        )
    assert result is True

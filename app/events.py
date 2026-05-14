import json
from typing import Any

import asyncpg

from app.errors import ValidationError
from app.models import JobEvent
from app.time_utils import utcnow


def _row_to_job_event(row: Any) -> JobEvent:
    payload = row["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return JobEvent(
        id=row["id"],
        job_id=row["job_id"],
        recurring_job_id=row["recurring_job_id"],
        event_type=row["event_type"],
        payload=payload,
        created_at=row["created_at"],
    )


class EventRepository:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def append(
        self,
        event_type,
        payload,
        job_id=None,
        recurring_job_id=None,
    ) -> JobEvent:
        event_type = self._validate_event_type(event_type)
        payload = self._validate_payload(payload)
        if job_id is None and recurring_job_id is None:
            raise ValidationError("event must reference a job or recurring job")
        now = utcnow()
        row = await self._pool.fetchrow(
            """
            INSERT INTO job_events (
              job_id,
              recurring_job_id,
              event_type,
              payload,
              created_at
            )
            VALUES ($1, $2, $3, $4::jsonb, $5)
            RETURNING *;
            """,
            job_id,
            recurring_job_id,
            event_type,
            json.dumps(payload),
            now,
        )
        return _row_to_job_event(row)

    async def list_for_job(self, job_id: int) -> list[JobEvent]:
        rows = await self._pool.fetch(
            """
            SELECT *
            FROM job_events
            WHERE job_id = $1
            ORDER BY created_at ASC, id ASC;
            """,
            job_id,
        )
        return [_row_to_job_event(row) for row in rows]

    async def list_for_recurring_job(self, recurring_job_id: int) -> list[JobEvent]:
        rows = await self._pool.fetch(
            """
            SELECT *
            FROM job_events
            WHERE recurring_job_id = $1
            ORDER BY created_at ASC, id ASC;
            """,
            recurring_job_id,
        )
        return [_row_to_job_event(row) for row in rows]

    @staticmethod
    def _validate_event_type(event_type) -> str:
        if not isinstance(event_type, str):
            raise ValidationError("event_type must be a string")
        event_type = event_type.strip()
        if not event_type:
            raise ValidationError("event_type is required")
        return event_type

    @staticmethod
    def _validate_payload(payload) -> dict[str, Any]:
        if payload is None:
            return {}
        if not isinstance(payload, dict):
            raise ValidationError("payload must be an object")
        return payload

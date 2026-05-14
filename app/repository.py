from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

from app.errors import NotFoundError, ValidationError
from app.models import (
    Job,
    JobStatus,
    MisfirePolicy,
    OverlapPolicy,
    RecurringJob,
    RecurringStatus,
    ScheduleType,
)
from app.time_utils import bucket_start_for, utcnow


def _to_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _row_to_job(row: Any) -> Job:
    return Job(
        id=row["id"],
        description=row["description"],
        scheduled_at=row["scheduled_at"],
        bucket_start=row["bucket_start"],
        status=JobStatus(row["status"]),
        attempts=row["attempts"],
        max_attempts=row["max_attempts"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        idempotency_key=row["idempotency_key"],
        recurring_job_id=row["recurring_job_id"],
        result=row["result"],
        error=row["error"],
        cancel_requested=row["cancel_requested"],
        locked_by=row["locked_by"],
        lease_expires_at=row["lease_expires_at"],
        enqueued_at=row["enqueued_at"],
        started_at=row["started_at"],
        completed_at=row["completed_at"],
        cancelled_at=row["cancelled_at"],
    )


def _row_to_recurring_job(row: Any) -> RecurringJob:
    return RecurringJob(
        id=row["id"],
        description=row["description"],
        schedule_type=ScheduleType(row["schedule_type"]),
        schedule_expr=row["schedule_expr"],
        timezone=row["timezone"],
        next_run_at=row["next_run_at"],
        status=RecurringStatus(row["status"]),
        misfire_policy=MisfirePolicy(row["misfire_policy"]),
        overlap_policy=OverlapPolicy(row["overlap_policy"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        last_materialized_at=row["last_materialized_at"],
    )


class JobRepository:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def create_job(
        self,
        description,
        scheduled_at,
        idempotency_key=None,
        recurring_job_id=None,
        status=JobStatus.PENDING,
        max_attempts=3,
    ) -> Job:
        description = self._validate_description(description)
        scheduled_at = self._validate_scheduled_at(scheduled_at)
        status = self._validate_status(status)
        max_attempts = self._validate_max_attempts(max_attempts)
        idempotency_key = self._validate_idempotency_key(idempotency_key)
        recurring_job_id = await self._validate_recurring_job_id(recurring_job_id)
        now = utcnow()
        try:
            row = await self._pool.fetchrow(
                """
                INSERT INTO jobs (
                  description,
                  scheduled_at,
                  bucket_start,
                  status,
                  attempts,
                  max_attempts,
                  idempotency_key,
                  recurring_job_id,
                  created_at,
                  updated_at
                )
                VALUES ($1, $2, $3, $4, 0, $5, $6, $7, $8, $8)
                ON CONFLICT (idempotency_key) DO UPDATE
                SET idempotency_key = EXCLUDED.idempotency_key
                RETURNING *;
                """,
                description,
                scheduled_at,
                bucket_start_for(scheduled_at),
                status.value,
                max_attempts,
                idempotency_key,
                recurring_job_id,
                now,
            )
        except asyncpg.ForeignKeyViolationError as exc:
            raise ValidationError("recurring_job_id does not reference an existing recurring job") from exc
        return _row_to_job(row)

    async def list_jobs(
        self,
        status=None,
        limit=50,
        offset=0,
        recurring_job_id=None,
    ) -> list[Job]:
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        if offset < 0:
            raise ValidationError("offset must be non-negative")

        clauses = []
        args: list[Any] = []
        if status is not None:
            args.append(JobStatus(status).value)
            clauses.append(f"status = ${len(args)}")
        if recurring_job_id is not None:
            args.append(recurring_job_id)
            clauses.append(f"recurring_job_id = ${len(args)}")

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        args.extend([limit, offset])
        rows = await self._pool.fetch(
            f"""
            SELECT *
            FROM jobs
            {where}
            ORDER BY id ASC
            LIMIT ${len(args) - 1}
            OFFSET ${len(args)};
            """,
            *args,
        )
        return [_row_to_job(row) for row in rows]

    async def get_job(self, job_id: int) -> Job | None:
        row = await self._pool.fetchrow("SELECT * FROM jobs WHERE id = $1;", job_id)
        if row is None:
            return None
        return _row_to_job(row)

    async def cancel_job(self, job_id: int, reason: str | None = None) -> Job:
        reason = self._validate_optional_text(reason, "reason")
        now = utcnow()
        row = await self._pool.fetchrow(
            """
            UPDATE jobs
            SET status = CASE
                  WHEN status IN ('pending', 'blocked', 'queued') THEN 'cancelled'
                  ELSE status
                END,
                cancel_requested = CASE
                  WHEN status = 'running' THEN TRUE
                  ELSE cancel_requested
                END,
                error = CASE
                  WHEN status = 'running' THEN COALESCE($2, error)
                  WHEN status IN ('pending', 'blocked', 'queued') THEN $2
                  ELSE error
                END,
                cancelled_at = CASE
                  WHEN status IN ('pending', 'blocked', 'queued') THEN $3
                  ELSE cancelled_at
                END,
                updated_at = $3
            WHERE id = $1
              AND status IN ('pending', 'blocked', 'queued', 'running')
            RETURNING *;
            """,
            job_id,
            reason,
            now,
        )
        if row is None:
            refreshed = await self.get_job(job_id)
            if refreshed is None:
                raise NotFoundError(f"Job {job_id} was not found")
            return refreshed
        return _row_to_job(row)

    async def claim_due_jobs(self, now, limit=100) -> list[Job]:
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        now = _to_utc(now)
        rows = await self._pool.fetch(
            """
            WITH due AS (
              SELECT id
              FROM jobs
              WHERE status = 'pending'
                AND scheduled_at <= $1
              ORDER BY scheduled_at ASC, id ASC
              LIMIT $2
              FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs
            SET status = 'queued',
                enqueued_at = $1,
                updated_at = $1
            WHERE id IN (SELECT id FROM due)
            RETURNING *;
            """,
            now,
            limit,
        )
        jobs = [_row_to_job(row) for row in rows]
        return sorted(jobs, key=lambda job: (job.scheduled_at, job.id))

    async def start_job(
        self,
        job_id: int,
        worker_id: str,
        lease_seconds: int,
    ) -> Job | None:
        worker_id = self._validate_worker_id(worker_id)
        if lease_seconds < 1:
            raise ValidationError("lease_seconds must be at least 1")

        now = utcnow()
        row = await self._pool.fetchrow(
            """
            UPDATE jobs
            SET status = 'running',
                locked_by = $2,
                lease_expires_at = $3,
                started_at = $4,
                updated_at = $4
            WHERE id = $1
              AND status = 'queued'
            RETURNING *;
            """,
            job_id,
            worker_id,
            now + timedelta(seconds=lease_seconds),
            now,
        )
        if row is None:
            return None
        return _row_to_job(row)

    async def complete_job(self, job_id: int, result: str) -> Job:
        result = self._validate_optional_text(result, "result")
        now = utcnow()
        row = await self._pool.fetchrow(
            """
            UPDATE jobs
            SET status = 'completed',
                result = $2,
                locked_by = NULL,
                lease_expires_at = NULL,
                completed_at = $3,
                updated_at = $3
            WHERE id = $1
              AND status = 'running'
            RETURNING *;
            """,
            job_id,
            result,
            now,
        )
        return await self._updated_or_existing(job_id, row)

    async def fail_or_retry_job(self, job_id: int, error: str) -> Job:
        error = self._validate_optional_text(error, "error")
        now = utcnow()
        row = await self._pool.fetchrow(
            """
            UPDATE jobs
            SET attempts = attempts + 1,
                status = CASE
                  WHEN attempts + 1 < max_attempts THEN 'pending'
                  ELSE 'failed'
                END,
                error = $2,
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = CASE
                  WHEN attempts + 1 < max_attempts THEN NULL
                  ELSE enqueued_at
                END,
                started_at = CASE
                  WHEN attempts + 1 < max_attempts THEN NULL
                  ELSE started_at
                END,
                updated_at = $3
            WHERE id = $1
              AND status = 'running'
            RETURNING *;
            """,
            job_id,
            error,
            now,
        )
        return await self._updated_or_existing(job_id, row)

    async def reset_inflight_jobs_on_startup(self) -> int:
        now = utcnow()
        result = await self._pool.execute(
            """
            UPDATE jobs
            SET status = 'pending',
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = NULL,
                started_at = NULL,
                updated_at = $1
            WHERE status IN ('queued', 'running');
            """,
            now,
        )
        return int(result.rsplit(" ", 1)[-1])

    async def _updated_or_existing(self, job_id: int, row: Any) -> Job:
        if row is not None:
            return _row_to_job(row)
        job = await self.get_job(job_id)
        if job is None:
            raise NotFoundError(f"Job {job_id} was not found")
        return job

    @staticmethod
    def _validate_description(description: str) -> str:
        if not isinstance(description, str):
            raise ValidationError("description must be a string")
        description = description.strip()
        if not description:
            raise ValidationError("description is required")
        if len(description) > 2000:
            raise ValidationError("description must be 2000 characters or fewer")
        return description

    @staticmethod
    def _validate_scheduled_at(scheduled_at: datetime) -> datetime:
        if not isinstance(scheduled_at, datetime):
            raise ValidationError("scheduled_at must be a datetime")
        return _to_utc(scheduled_at)

    @staticmethod
    def _validate_status(status: JobStatus) -> JobStatus:
        try:
            return JobStatus(status)
        except ValueError as exc:
            raise ValidationError("status is invalid") from exc

    @staticmethod
    def _validate_max_attempts(max_attempts: int) -> int:
        if not isinstance(max_attempts, int) or isinstance(max_attempts, bool):
            raise ValidationError("max_attempts must be an integer")
        if max_attempts < 1:
            raise ValidationError("max_attempts must be at least 1")
        return max_attempts

    @staticmethod
    def _validate_idempotency_key(idempotency_key: str | None) -> str | None:
        if idempotency_key is None:
            return None
        if not isinstance(idempotency_key, str):
            raise ValidationError("idempotency_key must be a string")
        idempotency_key = idempotency_key.strip()
        if not idempotency_key:
            raise ValidationError("idempotency_key must not be empty")
        if len(idempotency_key) > 128:
            raise ValidationError("idempotency_key must be 128 characters or fewer")
        return idempotency_key

    async def _validate_recurring_job_id(self, recurring_job_id: int | None) -> int | None:
        if recurring_job_id is None:
            return None
        if not isinstance(recurring_job_id, int) or isinstance(recurring_job_id, bool):
            raise ValidationError("recurring_job_id must be an integer")
        if recurring_job_id < 1:
            raise ValidationError("recurring_job_id must be a positive integer")

        exists = await self._pool.fetchval(
            "SELECT EXISTS (SELECT 1 FROM recurring_jobs WHERE id = $1);",
            recurring_job_id,
        )
        if not exists:
            raise ValidationError("recurring_job_id does not reference an existing recurring job")
        return recurring_job_id

    @staticmethod
    def _validate_optional_text(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValidationError(f"{field_name} must be a string")
        value = value.strip()
        if len(value) > 2000:
            raise ValidationError(f"{field_name} must be 2000 characters or fewer")
        return value

    @staticmethod
    def _validate_worker_id(worker_id: str) -> str:
        if not isinstance(worker_id, str):
            raise ValidationError("worker_id must be a string")
        worker_id = worker_id.strip()
        if not worker_id:
            raise ValidationError("worker_id is required")
        return worker_id

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg

from app.errors import NotFoundError, ValidationError
from app.models import (
    Job,
    JobDependency,
    JobStatus,
    MisfirePolicy,
    OverlapPolicy,
    RecurringJob,
    RecurringStatus,
    ScheduleType,
    TriggerStatus,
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


def _row_to_job_dependency(row: Any) -> JobDependency:
    return JobDependency(
        id=row["id"],
        parent_job_id=row["parent_job_id"],
        child_job_id=row["child_job_id"],
        trigger_status=TriggerStatus(row["trigger_status"]),
        created_at=row["created_at"],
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
        conn=None,
    ) -> Job:
        job, _ = await self.create_job_with_inserted(
            description,
            scheduled_at,
            idempotency_key=idempotency_key,
            recurring_job_id=recurring_job_id,
            status=status,
            max_attempts=max_attempts,
            conn=conn,
        )
        return job

    async def create_job_with_inserted(
        self,
        description,
        scheduled_at,
        idempotency_key=None,
        recurring_job_id=None,
        status=JobStatus.PENDING,
        max_attempts=3,
        conn=None,
    ) -> tuple[Job, bool]:
        description = self._validate_description(description)
        scheduled_at = self._validate_scheduled_at(scheduled_at)
        status = self._validate_status(status)
        max_attempts = self._validate_max_attempts(max_attempts)
        idempotency_key = self._validate_idempotency_key(idempotency_key)
        now = utcnow()
        executor = conn or self._pool
        recurring_job_id = await self._validate_recurring_job_id(recurring_job_id, executor)
        self._validate_recurring_idempotency_key(idempotency_key, recurring_job_id, scheduled_at)
        try:
            row = await executor.fetchrow(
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
                ON CONFLICT (idempotency_key) DO NOTHING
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
        inserted = row is not None
        if row is None:
            if idempotency_key is None:
                raise ValidationError("job could not be created")
            row = await executor.fetchrow(
                "SELECT * FROM jobs WHERE idempotency_key = $1;",
                idempotency_key,
            )
            if row is None:
                raise ValidationError("idempotency_key conflict could not be resolved")
        job = _row_to_job(row)
        self._validate_recurring_idempotency_result(
            job,
            description,
            scheduled_at,
            recurring_job_id,
        )
        return job, inserted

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

    async def get_job(self, job_id: int, conn=None) -> Job | None:
        executor = conn or self._pool
        row = await executor.fetchrow("SELECT * FROM jobs WHERE id = $1;", job_id)
        if row is None:
            return None
        return _row_to_job(row)

    async def get_job_by_idempotency_key(self, idempotency_key: str, conn=None) -> Job | None:
        idempotency_key = self._validate_idempotency_key(idempotency_key)
        if idempotency_key is None:
            raise ValidationError("idempotency_key is required")
        executor = conn or self._pool
        row = await executor.fetchrow(
            "SELECT * FROM jobs WHERE idempotency_key = $1;",
            idempotency_key,
        )
        if row is None:
            return None
        return _row_to_job(row)

    async def get_job_for_update(self, job_id: int, conn) -> Job | None:
        row = await conn.fetchrow(
            """
            SELECT *
            FROM jobs
            WHERE id = $1
            FOR UPDATE;
            """,
            job_id,
        )
        if row is None:
            return None
        return _row_to_job(row)

    async def cancel_job(self, job_id: int, reason: str | None = None) -> Job:
        job, _ = await self.cancel_job_with_change(job_id, reason)
        return job

    async def cancel_job_with_change(
        self,
        job_id: int,
        reason: str | None = None,
    ) -> tuple[Job, bool]:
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
              AND (
                status IN ('pending', 'blocked', 'queued')
                OR (status = 'running' AND cancel_requested = FALSE)
              )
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
            return refreshed, False
        return _row_to_job(row), True

    async def claim_due_jobs(self, now, limit=100) -> list[Job]:
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        now = _to_utc(now)
        rows = await self._pool.fetch(
            """
            WITH due AS (
              SELECT job.id
              FROM jobs AS job
              WHERE job.status = 'pending'
                AND job.scheduled_at <= $1
                AND NOT EXISTS (
                  SELECT 1
                  FROM job_dependencies AS dependency
                  INNER JOIN jobs AS parent
                    ON parent.id = dependency.parent_job_id
                  WHERE dependency.child_job_id = job.id
                    AND NOT (
                      (dependency.trigger_status = 'completed' AND parent.status = 'completed')
                      OR (dependency.trigger_status = 'failed' AND parent.status = 'failed')
                      OR (
                        dependency.trigger_status = 'any'
                        AND parent.status IN ('completed', 'failed')
                      )
                    )
                )
              ORDER BY job.scheduled_at ASC, job.id ASC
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
            UPDATE jobs AS job
            SET status = 'running',
                locked_by = $2,
                lease_expires_at = $3,
                started_at = $4,
                updated_at = $4
            WHERE job.id = $1
              AND job.status = 'queued'
              AND NOT EXISTS (
                SELECT 1
                FROM job_dependencies AS dependency
                INNER JOIN jobs AS parent
                  ON parent.id = dependency.parent_job_id
                WHERE dependency.child_job_id = job.id
                  AND NOT (
                    (dependency.trigger_status = 'completed' AND parent.status = 'completed')
                    OR (dependency.trigger_status = 'failed' AND parent.status = 'failed')
                    OR (
                      dependency.trigger_status = 'any'
                      AND parent.status IN ('completed', 'failed')
                    )
                  )
              )
            RETURNING job.*;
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
        job, _ = await self.complete_job_with_change(job_id, result)
        return job

    async def complete_job_with_change(self, job_id: int, result: str) -> tuple[Job, bool]:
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
        if row is not None:
            return _row_to_job(row), True
        return await self._updated_or_existing(job_id, row), False

    async def fail_or_retry_job(self, job_id: int, error: str) -> Job:
        job, _ = await self.fail_or_retry_job_with_change(job_id, error)
        return job

    async def fail_or_retry_job_with_change(self, job_id: int, error: str) -> tuple[Job, bool]:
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
        if row is not None:
            return _row_to_job(row), True
        return await self._updated_or_existing(job_id, row), False

    async def cancel_running_job(self, job_id: int, result: str) -> Job:
        job, _ = await self.cancel_running_job_with_change(job_id, result)
        return job

    async def cancel_running_job_with_change(self, job_id: int, result: str) -> tuple[Job, bool]:
        result = self._validate_optional_text(result, "result")
        now = utcnow()
        row = await self._pool.fetchrow(
            """
            UPDATE jobs
            SET status = 'cancelled',
                result = $2,
                locked_by = NULL,
                lease_expires_at = NULL,
                cancelled_at = $3,
                updated_at = $3
            WHERE id = $1
              AND status = 'running'
              AND cancel_requested = TRUE
            RETURNING *;
            """,
            job_id,
            result,
            now,
        )
        if row is not None:
            return _row_to_job(row), True
        return await self._updated_or_existing(job_id, row), False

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

    async def reset_expired_inflight_jobs(self, now=None, recovery_seconds=60) -> int:
        if not isinstance(recovery_seconds, int) or isinstance(recovery_seconds, bool):
            raise ValidationError("recovery_seconds must be an integer")
        if recovery_seconds < 1:
            raise ValidationError("recovery_seconds must be at least 1")
        now = _to_utc(now or utcnow())
        queued_cutoff = now - timedelta(seconds=recovery_seconds)
        result = await self._pool.execute(
            """
            UPDATE jobs
            SET status = 'pending',
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = NULL,
                started_at = NULL,
                updated_at = $1
            WHERE (
                status = 'queued'
                AND enqueued_at IS NOT NULL
                AND enqueued_at <= $2
              )
              OR (
                status = 'running'
                AND lease_expires_at IS NOT NULL
                AND lease_expires_at <= $1
              );
            """,
            now,
            queued_cutoff,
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

    @staticmethod
    def _is_recurring_idempotency_key(idempotency_key: str | None) -> bool:
        return idempotency_key is not None and idempotency_key.startswith("recurring:")

    @staticmethod
    def _expected_recurring_idempotency_key(recurring_job_id: int, scheduled_at: datetime) -> str:
        scheduled_at = _to_utc(scheduled_at).replace(microsecond=0)
        timestamp = scheduled_at.isoformat().replace("+00:00", "Z")
        return f"recurring:{recurring_job_id}:{timestamp}"

    @classmethod
    def _validate_recurring_idempotency_key(
        cls,
        idempotency_key: str | None,
        recurring_job_id: int | None,
        scheduled_at: datetime,
    ) -> None:
        if not cls._is_recurring_idempotency_key(idempotency_key):
            return
        if recurring_job_id is None:
            raise ValidationError("recurring idempotency_key is reserved for recurring jobs")
        expected_key = cls._expected_recurring_idempotency_key(recurring_job_id, scheduled_at)
        if idempotency_key != expected_key:
            raise ValidationError("recurring idempotency_key does not match the occurrence")

    @classmethod
    def _validate_recurring_idempotency_result(
        cls,
        job: Job,
        description: str,
        scheduled_at: datetime,
        recurring_job_id: int | None,
    ) -> None:
        if not cls._is_recurring_idempotency_key(job.idempotency_key):
            return
        if (
            job.description != description
            or _to_utc(job.scheduled_at) != scheduled_at
            or job.recurring_job_id != recurring_job_id
        ):
            raise ValidationError("recurring idempotency_key conflicts with a different job")

    async def _validate_recurring_job_id(
        self,
        recurring_job_id: int | None,
        executor=None,
    ) -> int | None:
        if recurring_job_id is None:
            return None
        if not isinstance(recurring_job_id, int) or isinstance(recurring_job_id, bool):
            raise ValidationError("recurring_job_id must be an integer")
        if recurring_job_id < 1:
            raise ValidationError("recurring_job_id must be a positive integer")

        executor = executor or self._pool
        exists = await executor.fetchval(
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


class DependencyRepository:
    _DEPENDENCY_GRAPH_LOCK_KEY = 901337

    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                yield conn

    async def lock_dependency_graph(self, conn) -> None:
        await conn.fetchval(
            "SELECT pg_advisory_xact_lock($1);",
            self._DEPENDENCY_GRAPH_LOCK_KEY,
        )

    async def create_dependency(
        self,
        parent_job_id: int,
        child_job_id: int,
        trigger_status: TriggerStatus,
        conn=None,
    ) -> JobDependency:
        parent_job_id = self._validate_job_id(parent_job_id, "parent_job_id")
        child_job_id = self._validate_job_id(child_job_id, "child_job_id")
        trigger_status = self._validate_trigger_status(trigger_status)
        now = utcnow()
        executor = conn or self._pool
        try:
            row = await executor.fetchrow(
                """
                INSERT INTO job_dependencies (
                  parent_job_id,
                  child_job_id,
                  trigger_status,
                  created_at
                )
                VALUES ($1, $2, $3, $4)
                RETURNING *;
                """,
                parent_job_id,
                child_job_id,
                trigger_status.value,
                now,
            )
        except asyncpg.UniqueViolationError as exc:
            raise ValidationError("dependency already exists") from exc
        except asyncpg.CheckViolationError as exc:
            raise ValidationError("dependency cannot reference the same job") from exc
        except asyncpg.ForeignKeyViolationError as exc:
            raise ValidationError("dependency references a missing job") from exc
        return _row_to_job_dependency(row)

    async def get_dependency(
        self,
        parent_job_id: int,
        child_job_id: int,
        conn=None,
    ) -> JobDependency | None:
        parent_job_id = self._validate_job_id(parent_job_id, "parent_job_id")
        child_job_id = self._validate_job_id(child_job_id, "child_job_id")
        executor = conn or self._pool
        row = await executor.fetchrow(
            """
            SELECT *
            FROM job_dependencies
            WHERE parent_job_id = $1
              AND child_job_id = $2;
            """,
            parent_job_id,
            child_job_id,
        )
        if row is None:
            return None
        return _row_to_job_dependency(row)

    async def list_for_job(self, job_id: int, conn=None) -> list[JobDependency]:
        job_id = self._validate_job_id(job_id, "job_id")
        executor = conn or self._pool
        rows = await executor.fetch(
            """
            SELECT *
            FROM job_dependencies
            WHERE parent_job_id = $1
               OR child_job_id = $1
            ORDER BY id ASC;
            """,
            job_id,
        )
        return [_row_to_job_dependency(row) for row in rows]

    async def parents_for_child(self, child_job_id: int, conn=None) -> list[JobDependency]:
        child_job_id = self._validate_job_id(child_job_id, "child_job_id")
        executor = conn or self._pool
        rows = await executor.fetch(
            """
            SELECT *
            FROM job_dependencies
            WHERE child_job_id = $1
            ORDER BY id ASC;
            """,
            child_job_id,
        )
        return [_row_to_job_dependency(row) for row in rows]

    async def children_for_parent(self, parent_job_id: int, conn=None) -> list[JobDependency]:
        parent_job_id = self._validate_job_id(parent_job_id, "parent_job_id")
        executor = conn or self._pool
        rows = await executor.fetch(
            """
            SELECT *
            FROM job_dependencies
            WHERE parent_job_id = $1
            ORDER BY id ASC;
            """,
            parent_job_id,
        )
        return [_row_to_job_dependency(row) for row in rows]

    async def has_path(self, start_job_id: int, target_job_id: int, conn=None) -> bool:
        start_job_id = self._validate_job_id(start_job_id, "start_job_id")
        target_job_id = self._validate_job_id(target_job_id, "target_job_id")
        executor = conn or self._pool
        return await executor.fetchval(
            """
            WITH RECURSIVE dependency_path(child_job_id) AS (
              SELECT child_job_id
              FROM job_dependencies
              WHERE parent_job_id = $1

              UNION

              SELECT dependency.child_job_id
              FROM job_dependencies dependency
              INNER JOIN dependency_path path
                ON dependency.parent_job_id = path.child_job_id
            )
            SELECT EXISTS (
              SELECT 1
              FROM dependency_path
              WHERE child_job_id = $2
            );
            """,
            start_job_id,
            target_job_id,
        )

    async def block_child_if_non_terminal(self, child_job_id: int, conn=None) -> Job | None:
        child_job_id = self._validate_job_id(child_job_id, "child_job_id")
        now = utcnow()
        executor = conn or self._pool
        row = await executor.fetchrow(
            """
            UPDATE jobs
            SET status = 'blocked',
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = NULL,
                started_at = NULL,
                updated_at = $2
            WHERE id = $1
              AND status IN ('pending', 'blocked', 'queued')
            RETURNING *;
            """,
            child_job_id,
            now,
        )
        if row is None:
            return None
        return _row_to_job(row)

    async def unblock_child_if_blocked(self, child_job_id: int, conn=None) -> Job | None:
        child_job_id = self._validate_job_id(child_job_id, "child_job_id")
        now = utcnow()
        executor = conn or self._pool
        row = await executor.fetchrow(
            """
            UPDATE jobs
            SET status = 'pending',
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = NULL,
                started_at = NULL,
                updated_at = $2
            WHERE id = $1
              AND status = 'blocked'
            RETURNING *;
            """,
            child_job_id,
            now,
        )
        if row is None:
            return None
        return _row_to_job(row)

    async def unblock_satisfied_blocked_children(self, limit=100, conn=None) -> list[Job]:
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ValidationError("limit must be an integer")
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        now = utcnow()
        executor = conn or self._pool
        rows = await executor.fetch(
            """
            WITH satisfied AS (
              SELECT child.id
              FROM jobs AS child
              WHERE child.status = 'blocked'
                AND EXISTS (
                  SELECT 1
                  FROM job_dependencies AS dependency
                  WHERE dependency.child_job_id = child.id
                )
                AND NOT EXISTS (
                  SELECT 1
                  FROM job_dependencies AS dependency
                  INNER JOIN jobs AS parent
                    ON parent.id = dependency.parent_job_id
                  WHERE dependency.child_job_id = child.id
                    AND NOT (
                      (dependency.trigger_status = 'completed' AND parent.status = 'completed')
                      OR (dependency.trigger_status = 'failed' AND parent.status = 'failed')
                      OR (
                        dependency.trigger_status = 'any'
                        AND parent.status IN ('completed', 'failed')
                      )
                    )
                )
              ORDER BY child.id ASC
              LIMIT $1
              FOR UPDATE OF child SKIP LOCKED
            )
            UPDATE jobs AS job
            SET status = 'pending',
                locked_by = NULL,
                lease_expires_at = NULL,
                enqueued_at = NULL,
                started_at = NULL,
                updated_at = $2
            WHERE job.id IN (SELECT id FROM satisfied)
            RETURNING job.*;
            """,
            limit,
            now,
        )
        return [_row_to_job(row) for row in rows]

    @staticmethod
    def _validate_job_id(job_id: int, field_name: str) -> int:
        if not isinstance(job_id, int) or isinstance(job_id, bool):
            raise ValidationError(f"{field_name} must be an integer")
        if job_id < 1:
            raise ValidationError(f"{field_name} must be a positive integer")
        return job_id

    @staticmethod
    def _validate_trigger_status(trigger_status: TriggerStatus) -> TriggerStatus:
        try:
            return TriggerStatus(trigger_status)
        except (TypeError, ValueError) as exc:
            raise ValidationError("trigger_status is invalid") from exc


class RecurringRepository:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                yield conn

    async def create_recurring_job(
        self,
        description,
        schedule_type,
        schedule_expr,
        timezone_name,
        next_run_at,
        misfire_policy,
        overlap_policy,
    ) -> RecurringJob:
        description = JobRepository._validate_description(description)
        schedule_type = self._validate_schedule_type(schedule_type)
        schedule_expr = self._validate_required_text(schedule_expr, "schedule_expr")
        timezone_name = self._validate_required_text(timezone_name, "timezone")
        next_run_at = self._validate_next_run_at(next_run_at)
        misfire_policy = self._validate_misfire_policy(misfire_policy)
        overlap_policy = self._validate_overlap_policy(overlap_policy)
        now = utcnow()

        row = await self._pool.fetchrow(
            """
            INSERT INTO recurring_jobs (
              description,
              schedule_type,
              schedule_expr,
              timezone,
              next_run_at,
              status,
              misfire_policy,
              overlap_policy,
              created_at,
              updated_at
            )
            VALUES ($1, $2, $3, $4, $5, 'active', $6, $7, $8, $8)
            RETURNING *;
            """,
            description,
            schedule_type.value,
            schedule_expr,
            timezone_name,
            next_run_at,
            misfire_policy.value,
            overlap_policy.value,
            now,
        )
        return _row_to_recurring_job(row)

    async def get_recurring_job(self, recurring_job_id: int, conn=None) -> RecurringJob | None:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        executor = conn or self._pool
        row = await executor.fetchrow(
            "SELECT * FROM recurring_jobs WHERE id = $1;",
            recurring_job_id,
        )
        if row is None:
            return None
        return _row_to_recurring_job(row)

    async def update_recurring_status(
        self,
        recurring_job_id: int,
        status: RecurringStatus,
        next_run_at=None,
        only_status: RecurringStatus | None = None,
        conn=None,
    ) -> RecurringJob:
        recurring, _ = await self.update_recurring_status_with_change(
            recurring_job_id,
            status,
            next_run_at=next_run_at,
            only_status=only_status,
            conn=conn,
        )
        return recurring

    async def update_recurring_status_with_change(
        self,
        recurring_job_id: int,
        status: RecurringStatus,
        next_run_at=None,
        only_status: RecurringStatus | None = None,
        conn=None,
    ) -> tuple[RecurringJob, bool]:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        status = self._validate_recurring_status(status)
        if only_status is not None:
            only_status = self._validate_recurring_status(only_status)
        if next_run_at is not None:
            next_run_at = self._validate_next_run_at(next_run_at)
        now = utcnow()

        status_filter = ""
        args = [recurring_job_id, status.value, next_run_at, now]
        if only_status is not None:
            args.append(only_status.value)
            status_filter = "AND status = $5"

        executor = conn or self._pool
        row = await executor.fetchrow(
            f"""
            WITH existing AS (
              SELECT status
              FROM recurring_jobs
              WHERE id = $1
                {status_filter}
              FOR UPDATE
            )
            UPDATE recurring_jobs
            SET status = $2,
                next_run_at = COALESCE($3, next_run_at),
                updated_at = $4
            FROM existing
            WHERE recurring_jobs.id = $1
            RETURNING recurring_jobs.*, existing.status AS previous_status;
            """,
            *args,
        )
        if row is None:
            refreshed = await self.get_recurring_job(recurring_job_id, conn=conn)
            if refreshed is None:
                raise NotFoundError(f"Recurring job {recurring_job_id} was not found")
            return refreshed, False
        return _row_to_recurring_job(row), row["previous_status"] != status.value

    async def cancel_recurring_job(
        self,
        recurring_job_id: int,
        conn=None,
        last_materialized_at=None,
    ) -> RecurringJob:
        recurring, _ = await self.cancel_recurring_job_with_change(
            recurring_job_id,
            conn=conn,
            last_materialized_at=last_materialized_at,
        )
        return recurring

    async def cancel_recurring_job_with_change(
        self,
        recurring_job_id: int,
        conn=None,
        last_materialized_at=None,
    ) -> tuple[RecurringJob, bool]:
        if last_materialized_at is None:
            return await self.update_recurring_status_with_change(
                recurring_job_id,
                RecurringStatus.CANCELLED,
                conn=conn,
            )

        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        last_materialized_at = _to_utc(last_materialized_at)
        now = utcnow()
        executor = conn or self._pool
        row = await executor.fetchrow(
            """
            WITH existing AS (
              SELECT status
              FROM recurring_jobs
              WHERE id = $1
              FOR UPDATE
            )
            UPDATE recurring_jobs
            SET status = 'cancelled',
                last_materialized_at = $2,
                updated_at = $3
            FROM existing
            WHERE recurring_jobs.id = $1
            RETURNING recurring_jobs.*, existing.status AS previous_status;
            """,
            recurring_job_id,
            last_materialized_at,
            now,
        )
        if row is None:
            refreshed = await self.get_recurring_job(recurring_job_id, conn=conn)
            if refreshed is None:
                raise NotFoundError(f"Recurring job {recurring_job_id} was not found")
            return refreshed, False
        return _row_to_recurring_job(row), row["previous_status"] != RecurringStatus.CANCELLED.value

    async def claim_due_recurring_jobs(
        self,
        now,
        limit: int,
        conn=None,
    ) -> list[RecurringJob]:
        """Return due recurring jobs.

        Passing an active transaction connection keeps selected rows locked for the caller's
        materialize-and-advance work. The no-connection form is a public compatibility
        snapshot helper; its internal transaction ends before rows are returned.
        """
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        if conn is None:
            async with self._pool.acquire() as acquired_conn:
                async with acquired_conn.transaction():
                    return await self._select_due_recurring_jobs(
                        now,
                        limit,
                        acquired_conn,
                    )
        is_in_transaction = getattr(conn, "is_in_transaction", None)
        if not callable(is_in_transaction) or not is_in_transaction():
            raise ValidationError("claim_due_recurring_jobs requires an active transaction")
        return await self._select_due_recurring_jobs(now, limit, conn)

    async def _select_due_recurring_jobs(self, now, limit: int, conn) -> list[RecurringJob]:
        now = _to_utc(now)
        rows = await conn.fetch(
            """
            SELECT *
            FROM recurring_jobs
            WHERE status = 'active'
              AND next_run_at <= $1
            ORDER BY next_run_at ASC, id ASC
            LIMIT $2
            FOR UPDATE SKIP LOCKED;
            """,
            now,
            limit,
        )
        recurring_jobs = [_row_to_recurring_job(row) for row in rows]
        return sorted(recurring_jobs, key=lambda job: (job.next_run_at, job.id))

    async def advance_next_run(
        self,
        recurring_job_id: int,
        next_run_at,
        materialized_at=None,
        conn=None,
    ) -> RecurringJob:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        next_run_at = self._validate_next_run_at(next_run_at)
        if materialized_at is not None:
            materialized_at = _to_utc(materialized_at)
        now = utcnow()
        executor = conn or self._pool
        row = await executor.fetchrow(
            """
            UPDATE recurring_jobs
            SET next_run_at = $2,
                last_materialized_at = COALESCE($3, last_materialized_at),
                updated_at = $4
            WHERE id = $1
            RETURNING *;
            """,
            recurring_job_id,
            next_run_at,
            materialized_at,
            now,
        )
        if row is None:
            raise NotFoundError(f"Recurring job {recurring_job_id} was not found")
        return _row_to_recurring_job(row)

    async def has_non_terminal_occurrence(self, recurring_job_id: int, conn=None) -> bool:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        executor = conn or self._pool
        return await executor.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM jobs
              WHERE recurring_job_id = $1
                AND status IN ('pending', 'blocked', 'queued', 'running')
            );
            """,
            recurring_job_id,
        )

    async def list_occurrences(
        self,
        recurring_job_id: int,
        limit=50,
        offset=0,
    ) -> list[Job]:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        if offset < 0:
            raise ValidationError("offset must be non-negative")
        rows = await self._pool.fetch(
            """
            SELECT *
            FROM jobs
            WHERE recurring_job_id = $1
            ORDER BY scheduled_at ASC, id ASC
            LIMIT $2
            OFFSET $3;
            """,
            recurring_job_id,
            limit,
            offset,
        )
        return [_row_to_job(row) for row in rows]

    async def cancel_pending_occurrences(
        self,
        recurring_job_id: int,
        reason: str,
        conn=None,
    ) -> list[Job]:
        recurring_job_id = self._validate_recurring_job_id(recurring_job_id)
        reason = JobRepository._validate_optional_text(reason, "reason")
        now = utcnow()
        executor = conn or self._pool
        rows = await executor.fetch(
            """
            UPDATE jobs
            SET status = 'cancelled',
                error = $2,
                cancelled_at = $3,
                updated_at = $3
            WHERE recurring_job_id = $1
              AND status IN ('pending', 'blocked', 'queued')
            RETURNING *;
            """,
            recurring_job_id,
            reason,
            now,
        )
        return [_row_to_job(row) for row in rows]

    @staticmethod
    def _validate_recurring_job_id(recurring_job_id: int) -> int:
        if not isinstance(recurring_job_id, int) or isinstance(recurring_job_id, bool):
            raise ValidationError("recurring_job_id must be an integer")
        if recurring_job_id < 1:
            raise ValidationError("recurring_job_id must be a positive integer")
        return recurring_job_id

    @staticmethod
    def _validate_required_text(value: str, field_name: str) -> str:
        if not isinstance(value, str):
            raise ValidationError(f"{field_name} must be a string")
        value = value.strip()
        if not value:
            raise ValidationError(f"{field_name} is required")
        return value

    @staticmethod
    def _validate_schedule_type(schedule_type: ScheduleType) -> ScheduleType:
        try:
            return ScheduleType(schedule_type)
        except ValueError as exc:
            raise ValidationError("schedule_type is invalid") from exc

    @staticmethod
    def _validate_recurring_status(status: RecurringStatus) -> RecurringStatus:
        try:
            return RecurringStatus(status)
        except ValueError as exc:
            raise ValidationError("status is invalid") from exc

    @staticmethod
    def _validate_misfire_policy(misfire_policy: MisfirePolicy) -> MisfirePolicy:
        try:
            return MisfirePolicy(misfire_policy)
        except ValueError as exc:
            raise ValidationError("misfire_policy is invalid") from exc

    @staticmethod
    def _validate_overlap_policy(overlap_policy: OverlapPolicy) -> OverlapPolicy:
        try:
            return OverlapPolicy(overlap_policy)
        except ValueError as exc:
            raise ValidationError("overlap_policy is invalid") from exc

    @staticmethod
    def _validate_next_run_at(next_run_at: datetime) -> datetime:
        if not isinstance(next_run_at, datetime):
            raise ValidationError("next_run_at must be a datetime")
        return _to_utc(next_run_at)

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadCronError, croniter
from dateutil.rrule import rrulestr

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
from app.repository import DependencyRepository, JobRepository, RecurringRepository
from app.time_utils import format_utc


TERMINAL_JOB_STATUSES = {
    JobStatus.COMPLETED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
}


@dataclass(frozen=True)
class AppServices:
    tasks: Any
    recurring: Any
    dependencies: Any
    events: Any


class TaskService:
    def __init__(
        self,
        job_repo: JobRepository,
        dependency_service=None,
        event_repo=None,
    ):
        self.job_repo = job_repo
        self.dependency_service = dependency_service
        self.event_repo = event_repo

    async def create_task(
        self,
        description,
        scheduled_at,
        idempotency_key=None,
        depends_on=None,
    ) -> Job:
        parent_job_ids = self._validate_depends_on(depends_on)
        if parent_job_ids and self.dependency_service is None:
            raise ValidationError("dependency service is required for depends_on")
        existing_job = None
        if idempotency_key is not None:
            existing_job = await self.job_repo.get_job_by_idempotency_key(idempotency_key)
            if existing_job is not None:
                return existing_job

        for parent_job_id in parent_job_ids:
            await self._get_existing_job(parent_job_id)

        job, inserted = await self.job_repo.create_job_with_inserted(
            description,
            scheduled_at,
            idempotency_key=idempotency_key,
            status=JobStatus.BLOCKED if parent_job_ids else JobStatus.PENDING,
        )
        if not inserted:
            return job
        if parent_job_ids:
            await self.dependency_service.create_dependencies(parent_job_ids, job.id)
        refreshed = await self.job_repo.get_job(job.id)
        if refreshed is None:
            raise NotFoundError(f"Job {job.id} was not found")
        if inserted:
            await self._append_event(
                "task.created",
                {
                    "job_id": refreshed.id,
                    "status": refreshed.status.value,
                    "idempotency_key": refreshed.idempotency_key,
                },
                job_id=refreshed.id,
            )
        return refreshed

    async def list_tasks(
        self,
        status=None,
        recurring_job_id=None,
        limit=50,
        offset=0,
    ) -> list[Job]:
        limit = self._validate_limit(limit)
        offset = self._validate_offset(offset)
        return await self.job_repo.list_jobs(
            status=status,
            recurring_job_id=recurring_job_id,
            limit=limit,
            offset=offset,
        )

    async def get_task(self, job_id: int) -> Job:
        return await self._get_existing_job(job_id)

    async def get_job(self, job_id: int) -> Job:
        return await self.get_task(job_id)

    async def cancel_task(self, job_id: int, reason: str | None = None) -> Job:
        job, changed = await self.job_repo.cancel_job_with_change(job_id, reason=reason)
        if changed:
            event_type = (
                "task.cancel_requested"
                if job.status == JobStatus.RUNNING and job.cancel_requested
                else "task.cancelled"
            )
            await self._append_event(
                event_type,
                {"job_id": job.id, "status": job.status.value, "reason": reason},
                job_id=job.id,
            )
        return job

    async def claim_due_jobs(self, now, limit=100) -> list[Job]:
        limit = self._validate_limit(limit)
        jobs = await self.job_repo.claim_due_jobs(now, limit=limit)
        for job in jobs:
            await self._append_event(
                "task.queued",
                {
                    "job_id": job.id,
                    "status": job.status.value,
                    "enqueued_at": format_utc(job.enqueued_at) if job.enqueued_at else None,
                },
                job_id=job.id,
            )
        return jobs

    async def reset_expired_inflight_jobs(self, now=None, recovery_seconds=60) -> int:
        return await self.job_repo.reset_expired_inflight_jobs(
            now,
            recovery_seconds=recovery_seconds,
        )

    async def start_job(self, job_id: int, worker_id: str, lease_seconds: int) -> Job | None:
        job = await self.job_repo.start_job(job_id, worker_id, lease_seconds)
        if job is not None:
            await self._append_event(
                "task.started",
                {
                    "job_id": job.id,
                    "worker_id": job.locked_by,
                    "lease_expires_at": (
                        format_utc(job.lease_expires_at) if job.lease_expires_at else None
                    ),
                },
                job_id=job.id,
            )
        return job

    async def complete_task(self, job_id: int, result: str) -> Job:
        job, changed = await self.job_repo.complete_job_with_change(job_id, result)
        if changed and job.status == JobStatus.COMPLETED:
            await self._append_event(
                "task.completed",
                {"job_id": job.id, "result": job.result},
                job_id=job.id,
            )
            if self.dependency_service is not None:
                await self.dependency_service.unblock_satisfied_children(job.id)
        return job

    async def complete_job(self, job_id: int, result: str) -> Job:
        return await self.complete_task(job_id, result)

    async def fail_or_retry_task(self, job_id: int, error: str) -> Job:
        job, changed = await self.job_repo.fail_or_retry_job_with_change(job_id, error)
        if not changed:
            return job
        if job.status == JobStatus.FAILED:
            await self._append_event(
                "task.failed",
                {"job_id": job.id, "attempts": job.attempts, "error": job.error},
                job_id=job.id,
            )
            if self.dependency_service is not None:
                await self.dependency_service.unblock_satisfied_children(job.id)
        elif job.status == JobStatus.PENDING:
            await self._append_event(
                "task.retry_scheduled",
                {"job_id": job.id, "attempts": job.attempts, "error": job.error},
                job_id=job.id,
            )
        return job

    async def fail_or_retry_job(self, job_id: int, error: str) -> Job:
        return await self.fail_or_retry_task(job_id, error)

    async def cancel_running_job(self, job_id: int, result: str) -> Job:
        job, changed = await self.job_repo.cancel_running_job_with_change(job_id, result)
        if changed and job.status == JobStatus.CANCELLED:
            await self._append_event(
                "task.cancelled",
                {"job_id": job.id, "status": job.status.value, "result": job.result},
                job_id=job.id,
            )
            if self.dependency_service is not None:
                await self.dependency_service.unblock_satisfied_children(job.id)
        return job

    async def _get_existing_job(self, job_id: int) -> Job:
        job = await self.job_repo.get_job(job_id)
        if job is None:
            raise NotFoundError(f"Job {job_id} was not found")
        return job

    async def _append_event(self, event_type: str, payload: dict, **references) -> None:
        if self.event_repo is None:
            return
        await self.event_repo.append(event_type, payload, **references)

    @staticmethod
    def _validate_depends_on(depends_on) -> list[int]:
        if depends_on is None:
            return []
        if not isinstance(depends_on, list):
            raise ValidationError("depends_on must be a list")
        parent_job_ids = []
        seen = set()
        for parent_job_id in depends_on:
            if not isinstance(parent_job_id, int) or isinstance(parent_job_id, bool):
                raise ValidationError("depends_on entries must be integers")
            if parent_job_id < 1:
                raise ValidationError("depends_on entries must be positive integers")
            if parent_job_id in seen:
                raise ValidationError("depends_on contains duplicate job_id")
            seen.add(parent_job_id)
            parent_job_ids.append(parent_job_id)
        return parent_job_ids

    @staticmethod
    def _validate_limit(limit: int) -> int:
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ValidationError("limit must be an integer")
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        return min(limit, 100)

    @staticmethod
    def _validate_offset(offset: int) -> int:
        if not isinstance(offset, int) or isinstance(offset, bool):
            raise ValidationError("offset must be an integer")
        if offset < 0:
            raise ValidationError("offset must be non-negative")
        return offset


class DependencyService:
    def __init__(
        self,
        dependency_repo: DependencyRepository,
        job_repo: JobRepository,
        event_repo=None,
    ):
        self.dependency_repo = dependency_repo
        self.job_repo = job_repo
        self.event_repo = event_repo

    async def create_dependency(
        self,
        parent_job_id: int,
        child_job_id: int,
        trigger_status="completed",
    ) -> JobDependency:
        dependencies = await self.create_dependencies(
            [parent_job_id],
            child_job_id,
            trigger_status=trigger_status,
        )
        return dependencies[0]

    async def create_dependencies(
        self,
        parent_job_ids: list[int],
        child_job_id: int,
        trigger_status="completed",
    ) -> list[JobDependency]:
        trigger_status = self._validate_trigger_status(trigger_status)
        if not parent_job_ids:
            return []

        seen_parent_job_ids = set()
        for parent_job_id in parent_job_ids:
            if parent_job_id == child_job_id:
                raise ValidationError("job cannot depend on itself")
            if parent_job_id in seen_parent_job_ids:
                raise ValidationError("parent_job_ids contains duplicate job_id")
            seen_parent_job_ids.add(parent_job_id)

        dependencies = []
        inserted_dependencies = []
        events = []
        async with self.dependency_repo.transaction() as conn:
            await self.dependency_repo.lock_dependency_graph(conn)
            child = await self._get_existing_job_for_update(child_job_id, conn)
            for parent_job_id in parent_job_ids:
                parent = await self._get_existing_job_for_update(parent_job_id, conn)
                existing = await self.dependency_repo.get_dependency(parent.id, child.id, conn=conn)
                if existing is not None:
                    if existing.trigger_status != trigger_status:
                        raise ValidationError(
                            "dependency already exists with a different trigger_status"
                        )
                    dependencies.append(existing)
                    continue
                if await self.dependency_repo.has_path(child.id, parent.id, conn=conn):
                    raise ValidationError("dependency cycle would be created")

                dependency = await self.dependency_repo.create_dependency(
                    parent.id,
                    child.id,
                    trigger_status,
                    conn=conn,
                )
                dependencies.append(dependency)
                inserted_dependencies.append(dependency)
            if inserted_dependencies and child.status not in TERMINAL_JOB_STATUSES:
                all_dependencies_satisfied = await self._all_parent_dependencies_satisfied(
                    child.id,
                    conn=conn,
                )
                if all_dependencies_satisfied:
                    updated = await self.dependency_repo.unblock_child_if_blocked(child.id, conn=conn)
                    if updated is not None:
                        events.append(
                            (
                                "task.unblocked",
                                {"job_id": updated.id, "reason": "dependency satisfied"},
                                updated.id,
                            )
                        )
                else:
                    if child.status == JobStatus.RUNNING:
                        raise ValidationError(
                            "cannot add unsatisfied dependency to a running job"
                        )
                    updated = await self.dependency_repo.block_child_if_non_terminal(
                        child.id,
                        conn=conn,
                    )
                    if updated is not None:
                        events.append(
                            (
                                "task.blocked",
                                {"job_id": updated.id, "reason": "dependency unsatisfied"},
                                updated.id,
                            )
                        )

        for dependency in inserted_dependencies:
            await self._append_event(
                "dependency.created",
                {
                    "dependency_id": dependency.id,
                    "parent_job_id": dependency.parent_job_id,
                    "child_job_id": dependency.child_job_id,
                    "trigger_status": dependency.trigger_status.value,
                },
                job_id=dependency.child_job_id,
            )
        for event_type, payload, event_job_id in events:
            await self._append_event(event_type, payload, job_id=event_job_id)
        return dependencies

    async def list_dependencies(self, job_id: int) -> list[JobDependency]:
        await self._get_existing_job(job_id)
        return await self.dependency_repo.list_for_job(job_id)

    async def unblock_satisfied_children(self, parent_job_id: int) -> list[Job]:
        unblocked = []
        events = []
        async with self.dependency_repo.transaction() as conn:
            await self.dependency_repo.lock_dependency_graph(conn)
            await self._get_existing_job_for_update(parent_job_id, conn)
            dependencies = await self.dependency_repo.children_for_parent(parent_job_id, conn=conn)
            for dependency in dependencies:
                child = await self._get_existing_job_for_update(dependency.child_job_id, conn)
                if child.status in TERMINAL_JOB_STATUSES:
                    continue
                all_dependencies_satisfied = await self._all_parent_dependencies_satisfied(
                    child.id,
                    conn=conn,
                )
                if child.status == JobStatus.BLOCKED and all_dependencies_satisfied:
                    updated = await self.dependency_repo.unblock_child_if_blocked(child.id, conn=conn)
                    if updated is not None:
                        unblocked.append(updated)
                        events.append(
                            (
                                "task.unblocked",
                                {
                                    "job_id": updated.id,
                                    "parent_job_id": parent_job_id,
                                    "dependency_id": dependency.id,
                                },
                                updated.id,
                            )
                        )
        for event_type, payload, event_job_id in events:
            await self._append_event(event_type, payload, job_id=event_job_id)
        return unblocked

    async def recover_satisfied_dependencies(self, limit=100) -> list[Job]:
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ValidationError("limit must be an integer")
        if limit < 0:
            raise ValidationError("limit must be non-negative")
        async with self.dependency_repo.transaction() as conn:
            await self.dependency_repo.lock_dependency_graph(conn)
            unblocked = await self.dependency_repo.unblock_satisfied_blocked_children(
                limit=limit,
                conn=conn,
            )
        for job in unblocked:
            await self._append_event(
                "task.unblocked",
                {"job_id": job.id, "reason": "dependency recovery"},
                job_id=job.id,
            )
        return unblocked

    async def _append_event(self, event_type: str, payload: dict, **references) -> None:
        if self.event_repo is None:
            return
        await self.event_repo.append(event_type, payload, **references)

    async def _all_parent_dependencies_satisfied(self, child_job_id: int, conn=None) -> bool:
        dependencies = await self.dependency_repo.parents_for_child(child_job_id, conn=conn)
        for dependency in dependencies:
            parent = await self.job_repo.get_job(dependency.parent_job_id, conn=conn)
            if parent is None or not self._dependency_is_satisfied(parent, dependency):
                return False
        return True

    @staticmethod
    def _dependency_is_satisfied(parent: Job, dependency: JobDependency) -> bool:
        if dependency.trigger_status == TriggerStatus.COMPLETED:
            return parent.status == JobStatus.COMPLETED
        if dependency.trigger_status == TriggerStatus.FAILED:
            return parent.status == JobStatus.FAILED
        return parent.status in {JobStatus.COMPLETED, JobStatus.FAILED}

    async def _get_existing_job(self, job_id: int, conn=None) -> Job:
        job = await self.job_repo.get_job(job_id, conn=conn)
        if job is None:
            raise NotFoundError(f"Job {job_id} was not found")
        return job

    async def _get_existing_job_for_update(self, job_id: int, conn) -> Job:
        job = await self.job_repo.get_job_for_update(job_id, conn=conn)
        if job is None:
            raise NotFoundError(f"Job {job_id} was not found")
        return job

    @staticmethod
    def _validate_trigger_status(trigger_status) -> TriggerStatus:
        try:
            return TriggerStatus(trigger_status)
        except (TypeError, ValueError) as exc:
            raise ValidationError("trigger_status is invalid") from exc


class RecurringService:
    def __init__(
        self,
        recurring_repo: RecurringRepository,
        job_repo: JobRepository,
        event_repo=None,
    ):
        self.recurring_repo = recurring_repo
        self.job_repo = job_repo
        self.event_repo = event_repo

    async def create_recurring(
        self,
        description,
        schedule_type,
        schedule_expr,
        timezone_name,
        now,
        misfire_policy="latest_only",
        overlap_policy="skip",
    ) -> RecurringJob:
        schedule_type = self._validate_schedule_type(schedule_type)
        timezone_name = self._validate_timezone_name(timezone_name)
        timezone_info = self._validate_timezone(timezone_name)
        misfire_policy = self._validate_misfire_policy(misfire_policy)
        overlap_policy = self._validate_overlap_policy(overlap_policy)
        schedule_expr = self._validate_schedule_expr(schedule_expr)
        if schedule_type == ScheduleType.RRULE:
            schedule_expr = self._normalize_rrule_expr(
                schedule_expr,
                now,
                timezone_name,
                timezone_info,
            )
        next_run_at = self._next_run_at(schedule_type, schedule_expr, timezone_info, now)

        recurring = await self.recurring_repo.create_recurring_job(
            description,
            schedule_type,
            schedule_expr,
            timezone_name,
            next_run_at,
            misfire_policy,
            overlap_policy,
        )
        await self._append_event(
            "recurring.created",
            {
                "recurring_job_id": recurring.id,
                "schedule_type": recurring.schedule_type.value,
                "next_run_at": format_utc(recurring.next_run_at),
            },
            recurring_job_id=recurring.id,
        )
        return recurring

    async def pause(self, recurring_job_id: int) -> RecurringJob:
        recurring, changed = await self.recurring_repo.update_recurring_status_with_change(
            recurring_job_id,
            RecurringStatus.PAUSED,
            only_status=RecurringStatus.ACTIVE,
        )
        if changed:
            await self._append_event(
                "recurring.paused",
                {"recurring_job_id": recurring.id, "status": recurring.status.value},
                recurring_job_id=recurring.id,
            )
        return recurring

    async def resume(self, recurring_job_id: int, now) -> RecurringJob:
        recurring = await self._get_existing(recurring_job_id)
        if recurring.status != RecurringStatus.PAUSED:
            return recurring
        timezone_info = self._validate_timezone(recurring.timezone)
        next_run_at = self._next_run_at(
            recurring.schedule_type,
            recurring.schedule_expr,
            timezone_info,
            now,
        )
        resumed, changed = await self.recurring_repo.update_recurring_status_with_change(
            recurring_job_id,
            RecurringStatus.ACTIVE,
            next_run_at=next_run_at,
            only_status=RecurringStatus.PAUSED,
        )
        if changed:
            await self._append_event(
                "recurring.resumed",
                {
                    "recurring_job_id": resumed.id,
                    "status": resumed.status.value,
                    "next_run_at": format_utc(resumed.next_run_at),
                },
                recurring_job_id=resumed.id,
            )
        return resumed

    async def cancel(
        self,
        recurring_job_id: int,
        cancel_pending_occurrences=False,
    ) -> RecurringJob:
        if not cancel_pending_occurrences:
            recurring, changed = await self.recurring_repo.cancel_recurring_job_with_change(
                recurring_job_id
            )
            if changed:
                await self._append_event(
                    "recurring.cancelled",
                    {"recurring_job_id": recurring.id, "cancel_pending_occurrences": False},
                    recurring_job_id=recurring.id,
                )
            return recurring

        async with self.recurring_repo.transaction() as conn:
            recurring, changed = await self.recurring_repo.cancel_recurring_job_with_change(
                recurring_job_id,
                conn=conn,
            )
            cancelled_occurrences = await self.recurring_repo.cancel_pending_occurrences(
                recurring_job_id,
                "recurring job cancelled",
                conn=conn,
            )
        if changed:
            await self._append_event(
                "recurring.cancelled",
                {
                    "recurring_job_id": recurring.id,
                    "cancel_pending_occurrences": True,
                    "cancelled_occurrence_count": len(cancelled_occurrences),
                },
                recurring_job_id=recurring.id,
            )
        for occurrence in cancelled_occurrences:
            await self._append_event(
                "task.cancelled",
                {
                    "job_id": occurrence.id,
                    "status": occurrence.status.value,
                    "reason": occurrence.error,
                    "recurring_job_id": recurring.id,
                },
                job_id=occurrence.id,
                recurring_job_id=recurring.id,
            )
        return recurring

    async def materialize_due(self, now, limit=100) -> list[Job]:
        now_utc = self._to_utc(now)
        occurrences: list[Job] = []
        materialized_events = []
        recurring_cancel_events = []

        async with self.recurring_repo.transaction() as conn:
            recurring_jobs = await self.recurring_repo.claim_due_recurring_jobs(
                now_utc,
                limit,
                conn=conn,
            )

            for recurring in recurring_jobs:
                occurrence = None
                skip_overlap = (
                    recurring.overlap_policy == OverlapPolicy.SKIP
                    and await self.recurring_repo.has_non_terminal_occurrence(
                        recurring.id,
                        conn=conn,
                    )
                )
                skip_misfire = (
                    recurring.misfire_policy == MisfirePolicy.SKIP
                    and recurring.next_run_at < now_utc
                )
                if not skip_overlap and not skip_misfire:
                    # Catch-up intentionally materializes one due occurrence per claim so watcher ticks stay bounded.
                    scheduled_at = self._materialized_scheduled_at(recurring, now_utc)
                    occurrence = await self.job_repo.create_job(
                        recurring.description,
                        scheduled_at,
                        idempotency_key=self._occurrence_idempotency_key(recurring.id, scheduled_at),
                        recurring_job_id=recurring.id,
                        conn=conn,
                    )
                    occurrences.append(occurrence)
                    materialized_events.append((recurring, occurrence))

                materialized_at = occurrence.scheduled_at if occurrence is not None else None
                next_run_at = self._next_after_materialization(
                    recurring,
                    now_utc,
                    advance_from_now=skip_overlap or skip_misfire,
                )
                if next_run_at is None:
                    await self.recurring_repo.cancel_recurring_job(
                        recurring.id,
                        conn=conn,
                        last_materialized_at=materialized_at,
                    )
                    recurring_cancel_events.append(recurring.id)
                else:
                    await self.recurring_repo.advance_next_run(
                        recurring.id,
                        next_run_at,
                        materialized_at,
                        conn=conn,
                    )

        for recurring, occurrence in materialized_events:
            await self._append_event(
                "recurring.materialized",
                {
                    "recurring_job_id": recurring.id,
                    "job_id": occurrence.id,
                    "scheduled_at": format_utc(occurrence.scheduled_at),
                },
                job_id=occurrence.id,
                recurring_job_id=recurring.id,
            )
        for recurring_job_id in recurring_cancel_events:
            await self._append_event(
                "recurring.cancelled",
                {"recurring_job_id": recurring_job_id, "reason": "no future occurrences"},
                recurring_job_id=recurring_job_id,
            )
        return occurrences

    async def _append_event(self, event_type: str, payload: dict, **references) -> None:
        if self.event_repo is None:
            return
        await self.event_repo.append(event_type, payload, **references)

    async def _get_existing(self, recurring_job_id: int) -> RecurringJob:
        recurring = await self.recurring_repo.get_recurring_job(recurring_job_id)
        if recurring is None:
            raise NotFoundError(f"Recurring job {recurring_job_id} was not found")
        return recurring

    def _next_after_materialization(
        self,
        recurring: RecurringJob,
        now,
        advance_from_now=False,
    ) -> datetime | None:
        timezone_info = self._validate_timezone(recurring.timezone)
        if advance_from_now or recurring.misfire_policy == MisfirePolicy.LATEST_ONLY:
            base = now
        else:
            base = recurring.next_run_at
        return self._next_run_at_or_none(
            recurring.schedule_type,
            recurring.schedule_expr,
            timezone_info,
            base,
        )

    def _materialized_scheduled_at(self, recurring: RecurringJob, now) -> datetime:
        if recurring.misfire_policy != MisfirePolicy.LATEST_ONLY:
            return recurring.next_run_at

        timezone_info = self._validate_timezone(recurring.timezone)
        latest_due = self._latest_due_at_or_none(
            recurring.schedule_type,
            recurring.schedule_expr,
            timezone_info,
            now,
        )
        if latest_due is None or latest_due < recurring.next_run_at:
            return recurring.next_run_at
        return latest_due

    @staticmethod
    def _occurrence_idempotency_key(recurring_job_id: int, scheduled_at: datetime) -> str:
        scheduled_at = RecurringService._to_utc(scheduled_at).replace(microsecond=0)
        timestamp = scheduled_at.isoformat().replace("+00:00", "Z")
        return f"recurring:{recurring_job_id}:{timestamp}"

    def _latest_due_at_or_none(
        self,
        schedule_type: ScheduleType,
        schedule_expr: str,
        timezone_info: ZoneInfo,
        now,
    ) -> datetime | None:
        schedule_expr = self._validate_schedule_expr(schedule_expr)
        now_local = self._to_utc(now).astimezone(timezone_info)
        if schedule_type == ScheduleType.CRON:
            return self._latest_cron_run(schedule_expr, now_local)
        if schedule_type == ScheduleType.RRULE:
            return self._latest_rrule_run(schedule_expr, now_local, timezone_info)
        raise ValidationError("schedule_type is invalid")

    @staticmethod
    def _latest_cron_run(schedule_expr: str, now_local: datetime) -> datetime:
        try:
            minute_boundary = now_local.replace(second=0, microsecond=0)
            if croniter.match(schedule_expr, minute_boundary):
                latest_run = minute_boundary
            else:
                latest_run = croniter(schedule_expr, now_local).get_prev(datetime)
        except (AttributeError, CroniterBadCronError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid cron expression") from exc
        return RecurringService._to_utc(latest_run)

    @staticmethod
    def _latest_rrule_run(
        schedule_expr: str,
        now_local: datetime,
        timezone_info: ZoneInfo,
    ) -> datetime | None:
        try:
            if RecurringService._rrule_has_dtstart(schedule_expr):
                rule = rrulestr(
                    RecurringService._apply_timezone_to_floating_dtstart(
                        schedule_expr,
                        RecurringService._timezone_key(timezone_info),
                    )
                )
            else:
                rule = rrulestr(schedule_expr, dtstart=now_local)
            latest_run = rule.before(now_local, inc=True)
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid RRULE") from exc
        if latest_run is None:
            return None
        if latest_run.tzinfo is None:
            latest_run = latest_run.replace(tzinfo=timezone_info)
        return RecurringService._to_utc(latest_run)

    def _next_run_at(
        self,
        schedule_type: ScheduleType,
        schedule_expr: str,
        timezone_info: ZoneInfo,
        now,
    ) -> datetime:
        next_run = self._next_run_at_or_none(schedule_type, schedule_expr, timezone_info, now)
        if next_run is None:
            raise ValidationError("schedule_expr has no future occurrences")
        return next_run

    def _next_run_at_or_none(
        self,
        schedule_type: ScheduleType,
        schedule_expr: str,
        timezone_info: ZoneInfo,
        now,
    ) -> datetime | None:
        schedule_expr = self._validate_schedule_expr(schedule_expr)
        now_local = self._to_utc(now).astimezone(timezone_info)
        if schedule_type == ScheduleType.CRON:
            return self._next_cron_run(schedule_expr, now_local)
        if schedule_type == ScheduleType.RRULE:
            return self._next_rrule_run(schedule_expr, now_local, timezone_info)
        raise ValidationError("schedule_type is invalid")

    @staticmethod
    def _next_cron_run(schedule_expr: str, now_local: datetime) -> datetime:
        try:
            iterator = croniter(schedule_expr, now_local)
            next_run = iterator.get_next(datetime)
        except (AttributeError, CroniterBadCronError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid cron expression") from exc
        return RecurringService._to_utc(next_run)

    @staticmethod
    def _next_rrule_run(
        schedule_expr: str,
        now_local: datetime,
        timezone_info: ZoneInfo,
    ) -> datetime | None:
        RecurringService._validate_rrule_expr_contains_rule(schedule_expr)
        try:
            if RecurringService._rrule_has_dtstart(schedule_expr):
                rule = rrulestr(
                    RecurringService._apply_timezone_to_floating_dtstart(
                        schedule_expr,
                        RecurringService._timezone_key(timezone_info),
                    )
                )
            else:
                rule = rrulestr(schedule_expr, dtstart=now_local)
            next_run = rule.after(now_local, inc=False)
        except (AttributeError, IndexError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid RRULE") from exc
        if next_run is None:
            return None
        if next_run.tzinfo is None:
            next_run = next_run.replace(tzinfo=timezone_info)
        return RecurringService._to_utc(next_run)

    @staticmethod
    def _normalize_rrule_expr(
        schedule_expr: str,
        now,
        timezone_name: str,
        timezone_info: ZoneInfo,
    ) -> str:
        RecurringService._validate_rrule_expr_contains_rule(schedule_expr)
        if RecurringService._rrule_has_dtstart(schedule_expr):
            return RecurringService._apply_timezone_to_floating_dtstart(
                schedule_expr,
                timezone_name,
            )
        now_local = RecurringService._to_utc(now).astimezone(timezone_info)
        first_run = RecurringService._first_rrule_run_local(schedule_expr, now_local, timezone_info)
        if first_run is None:
            raise ValidationError("schedule_expr has no future occurrences")
        dtstart = first_run.strftime("%Y%m%dT%H%M%S")
        if schedule_expr.upper().startswith("RRULE:"):
            rrule = schedule_expr
        else:
            rrule = f"RRULE:{schedule_expr}"
        return f"DTSTART;TZID={timezone_name}:{dtstart}\n{rrule}"

    @staticmethod
    def _first_rrule_run_local(
        schedule_expr: str,
        now_local: datetime,
        timezone_info: ZoneInfo,
    ) -> datetime | None:
        RecurringService._validate_rrule_expr_contains_rule(schedule_expr)
        try:
            rule = rrulestr(schedule_expr, dtstart=now_local)
            first_run = rule.after(now_local, inc=False)
        except (AttributeError, IndexError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid RRULE") from exc
        if first_run is None:
            return None
        if first_run.tzinfo is None:
            return first_run.replace(tzinfo=timezone_info)
        return first_run.astimezone(timezone_info)

    @staticmethod
    def _rrule_has_dtstart(schedule_expr: str) -> bool:
        return any(
            line.strip().upper().startswith("DTSTART")
            for line in schedule_expr.splitlines()
        )

    @staticmethod
    def _validate_rrule_expr_contains_rule(schedule_expr: str) -> None:
        lines = [line.strip() for line in schedule_expr.splitlines() if line.strip()]
        has_rrule_line = any(line.upper().startswith("RRULE:") for line in lines)
        has_bare_rrule_body = len(lines) == 1 and lines[0].upper().startswith("FREQ=")
        if not has_rrule_line and not has_bare_rrule_body:
            raise ValidationError("schedule_expr must contain an RRULE")

    @staticmethod
    def _apply_timezone_to_floating_dtstart(schedule_expr: str, timezone_name: str) -> str:
        lines = schedule_expr.splitlines()
        normalized = []
        for line in lines:
            stripped = line.strip()
            upper = stripped.upper()
            if upper.startswith("DTSTART:") and not stripped.endswith("Z"):
                normalized.append(f"DTSTART;TZID={timezone_name}:{stripped.split(':', 1)[1]}")
            else:
                normalized.append(line)
        return "\n".join(normalized)

    @staticmethod
    def _timezone_key(timezone_info: ZoneInfo) -> str:
        return getattr(timezone_info, "key", "UTC")

    @staticmethod
    def _validate_timezone_name(timezone_name: str) -> str:
        if not isinstance(timezone_name, str):
            raise ValidationError("timezone must be a string")
        timezone_name = timezone_name.strip()
        if not timezone_name:
            raise ValidationError("timezone is required")
        return timezone_name

    @staticmethod
    def _validate_timezone(timezone_name: str) -> ZoneInfo:
        timezone_name = RecurringService._validate_timezone_name(timezone_name)
        try:
            return ZoneInfo(timezone_name)
        except ZoneInfoNotFoundError as exc:
            raise ValidationError("timezone is invalid") from exc

    @staticmethod
    def _validate_schedule_type(schedule_type) -> ScheduleType:
        try:
            return ScheduleType(schedule_type)
        except (TypeError, ValueError) as exc:
            raise ValidationError("schedule_type is invalid") from exc

    @staticmethod
    def _validate_misfire_policy(misfire_policy) -> MisfirePolicy:
        try:
            return MisfirePolicy(misfire_policy)
        except (TypeError, ValueError) as exc:
            raise ValidationError("misfire_policy is invalid") from exc

    @staticmethod
    def _validate_overlap_policy(overlap_policy) -> OverlapPolicy:
        try:
            return OverlapPolicy(overlap_policy)
        except (TypeError, ValueError) as exc:
            raise ValidationError("overlap_policy is invalid") from exc

    @staticmethod
    def _validate_schedule_expr(schedule_expr) -> str:
        if not isinstance(schedule_expr, str):
            raise ValidationError("schedule_expr must be a string")
        schedule_expr = schedule_expr.strip()
        if not schedule_expr:
            raise ValidationError("schedule_expr is required")
        return schedule_expr

    @staticmethod
    def _to_utc(value: datetime) -> datetime:
        if not isinstance(value, datetime):
            raise ValidationError("now must be a datetime")
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

from datetime import datetime, timezone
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


TERMINAL_JOB_STATUSES = {
    JobStatus.COMPLETED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
}


class DependencyService:
    def __init__(
        self,
        dependency_repo: DependencyRepository,
        job_repo: JobRepository,
    ):
        self.dependency_repo = dependency_repo
        self.job_repo = job_repo

    async def create_dependency(
        self,
        parent_job_id: int,
        child_job_id: int,
        trigger_status="completed",
    ) -> JobDependency:
        trigger_status = self._validate_trigger_status(trigger_status)
        if parent_job_id == child_job_id:
            raise ValidationError("job cannot depend on itself")

        async with self.dependency_repo.transaction() as conn:
            await self.dependency_repo.lock_dependency_graph(conn)
            parent = await self._get_existing_job_for_update(parent_job_id, conn)
            child = await self._get_existing_job_for_update(child_job_id, conn)
            if await self.dependency_repo.has_path(child.id, parent.id, conn=conn):
                raise ValidationError("dependency cycle would be created")

            dependency = await self.dependency_repo.create_dependency(
                parent.id,
                child.id,
                trigger_status,
                conn=conn,
            )
            if child.status not in TERMINAL_JOB_STATUSES:
                if await self._all_parent_dependencies_satisfied(child.id, conn=conn):
                    await self.dependency_repo.unblock_child_if_blocked(child.id, conn=conn)
                else:
                    await self.dependency_repo.block_child_if_non_terminal(child.id, conn=conn)
            return dependency

    async def list_dependencies(self, job_id: int) -> list[JobDependency]:
        await self._get_existing_job(job_id)
        return await self.dependency_repo.list_for_job(job_id)

    async def unblock_satisfied_children(self, parent_job_id: int) -> list[Job]:
        await self._get_existing_job(parent_job_id)
        dependencies = await self.dependency_repo.children_for_parent(parent_job_id)
        unblocked = []
        for dependency in dependencies:
            child = await self.job_repo.get_job(dependency.child_job_id)
            if child is None or child.status in TERMINAL_JOB_STATUSES:
                continue
            all_dependencies_satisfied = await self._all_parent_dependencies_satisfied(child.id)
            if child.status == JobStatus.BLOCKED and all_dependencies_satisfied:
                updated = await self.dependency_repo.unblock_child_if_blocked(child.id)
                if updated is not None:
                    unblocked.append(updated)
        return unblocked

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

        return await self.recurring_repo.create_recurring_job(
            description,
            schedule_type,
            schedule_expr,
            timezone_name,
            next_run_at,
            misfire_policy,
            overlap_policy,
        )

    async def pause(self, recurring_job_id: int) -> RecurringJob:
        return await self.recurring_repo.update_recurring_status(
            recurring_job_id,
            RecurringStatus.PAUSED,
            only_status=RecurringStatus.ACTIVE,
        )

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
        return await self.recurring_repo.update_recurring_status(
            recurring_job_id,
            RecurringStatus.ACTIVE,
            next_run_at=next_run_at,
            only_status=RecurringStatus.PAUSED,
        )

    async def cancel(
        self,
        recurring_job_id: int,
        cancel_pending_occurrences=False,
    ) -> RecurringJob:
        if not cancel_pending_occurrences:
            return await self.recurring_repo.cancel_recurring_job(recurring_job_id)

        async with self.recurring_repo.transaction() as conn:
            recurring = await self.recurring_repo.cancel_recurring_job(recurring_job_id, conn=conn)
            await self.recurring_repo.cancel_pending_occurrences(
                recurring_job_id,
                "recurring job cancelled",
                conn=conn,
            )
        return recurring

    async def materialize_due(self, now, limit=100) -> list[Job]:
        now_utc = self._to_utc(now)
        occurrences: list[Job] = []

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
                else:
                    await self.recurring_repo.advance_next_run(
                        recurring.id,
                        next_run_at,
                        materialized_at,
                        conn=conn,
                    )

        return occurrences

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

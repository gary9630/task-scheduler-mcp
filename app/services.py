from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadCronError, croniter
from dateutil.rrule import rrulestr

from app.errors import NotFoundError, ValidationError
from app.models import (
    Job,
    MisfirePolicy,
    OverlapPolicy,
    RecurringJob,
    RecurringStatus,
    ScheduleType,
)
from app.repository import JobRepository, RecurringRepository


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
        timezone_info = self._validate_timezone(timezone_name)
        misfire_policy = self._validate_misfire_policy(misfire_policy)
        overlap_policy = self._validate_overlap_policy(overlap_policy)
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
        recurring = await self.recurring_repo.update_recurring_status(
            recurring_job_id,
            RecurringStatus.CANCELLED,
        )
        if cancel_pending_occurrences:
            await self.recurring_repo.cancel_pending_occurrences(
                recurring_job_id,
                "recurring job cancelled",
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
                skip_overlap = (
                    recurring.overlap_policy == OverlapPolicy.SKIP
                    and await self.recurring_repo.has_non_terminal_occurrence(
                        recurring.id,
                        conn=conn,
                    )
                )
                if not skip_overlap:
                    occurrence = await self.job_repo.create_job(
                        recurring.description,
                        recurring.next_run_at,
                        recurring_job_id=recurring.id,
                        conn=conn,
                    )
                    occurrences.append(occurrence)

                next_run_at = self._next_after_materialization(
                    recurring,
                    now_utc,
                    advance_from_now=skip_overlap,
                )
                await self.recurring_repo.advance_next_run(
                    recurring.id,
                    next_run_at,
                    now_utc,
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
    ) -> datetime:
        timezone_info = self._validate_timezone(recurring.timezone)
        if advance_from_now or recurring.misfire_policy == MisfirePolicy.LATEST_ONLY:
            base = now
        else:
            base = recurring.next_run_at
        return self._next_run_at(
            recurring.schedule_type,
            recurring.schedule_expr,
            timezone_info,
            base,
        )

    def _next_run_at(
        self,
        schedule_type: ScheduleType,
        schedule_expr: str,
        timezone_info: ZoneInfo,
        now,
    ) -> datetime:
        now_local = self._to_utc(now).astimezone(timezone_info)
        if schedule_type == ScheduleType.CRON:
            return self._next_cron_run(schedule_expr, now_local)
        if schedule_type == ScheduleType.RRULE:
            return self._next_rrule_run(schedule_expr, now_local)
        raise ValidationError("schedule_type is invalid")

    @staticmethod
    def _next_cron_run(schedule_expr: str, now_local: datetime) -> datetime:
        try:
            iterator = croniter(schedule_expr, now_local)
            next_run = iterator.get_next(datetime)
        except (CroniterBadCronError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid cron expression") from exc
        return RecurringService._to_utc(next_run)

    @staticmethod
    def _next_rrule_run(schedule_expr: str, now_local: datetime) -> datetime:
        try:
            rule = rrulestr(schedule_expr, dtstart=now_local)
            next_run = rule.after(now_local, inc=False)
        except (TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid RRULE") from exc
        if next_run is None:
            raise ValidationError("schedule_expr has no future occurrences")
        return RecurringService._to_utc(next_run)

    @staticmethod
    def _validate_timezone(timezone_name: str) -> ZoneInfo:
        if not isinstance(timezone_name, str):
            raise ValidationError("timezone must be a string")
        timezone_name = timezone_name.strip()
        if not timezone_name:
            raise ValidationError("timezone is required")
        try:
            return ZoneInfo(timezone_name)
        except ZoneInfoNotFoundError as exc:
            raise ValidationError("timezone is invalid") from exc

    @staticmethod
    def _validate_schedule_type(schedule_type) -> ScheduleType:
        try:
            return ScheduleType(schedule_type)
        except ValueError as exc:
            raise ValidationError("schedule_type is invalid") from exc

    @staticmethod
    def _validate_misfire_policy(misfire_policy) -> MisfirePolicy:
        try:
            return MisfirePolicy(misfire_policy)
        except ValueError as exc:
            raise ValidationError("misfire_policy is invalid") from exc

    @staticmethod
    def _validate_overlap_policy(overlap_policy) -> OverlapPolicy:
        try:
            return OverlapPolicy(overlap_policy)
        except ValueError as exc:
            raise ValidationError("overlap_policy is invalid") from exc

    @staticmethod
    def _to_utc(value: datetime) -> datetime:
        if not isinstance(value, datetime):
            raise ValidationError("now must be a datetime")
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

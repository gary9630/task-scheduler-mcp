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
        schedule_expr = self._validate_schedule_expr(schedule_expr)
        if schedule_type == ScheduleType.RRULE:
            schedule_expr = self._normalize_rrule_expr(schedule_expr, now, timezone_info)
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
                    advance_from_now=skip_overlap or skip_misfire,
                )
                if next_run_at is None:
                    await self.recurring_repo.cancel_recurring_job(recurring.id, conn=conn)
                else:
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
            return self._next_rrule_run(schedule_expr, now_local)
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
    def _next_rrule_run(schedule_expr: str, now_local: datetime) -> datetime | None:
        try:
            if RecurringService._rrule_has_dtstart(schedule_expr):
                rule = rrulestr(schedule_expr)
            else:
                rule = rrulestr(schedule_expr, dtstart=now_local)
            next_run = rule.after(now_local, inc=False)
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValidationError("schedule_expr is not a valid RRULE") from exc
        if next_run is None:
            return None
        return RecurringService._to_utc(next_run)

    @staticmethod
    def _normalize_rrule_expr(schedule_expr: str, now, timezone_info: ZoneInfo) -> str:
        if RecurringService._rrule_has_dtstart(schedule_expr):
            return schedule_expr
        now_local = RecurringService._to_utc(now).astimezone(timezone_info)
        first_run = RecurringService._next_rrule_run(schedule_expr, now_local)
        if first_run is None:
            raise ValidationError("schedule_expr has no future occurrences")
        dtstart = first_run.strftime("%Y%m%dT%H%M%SZ")
        if schedule_expr.upper().startswith("RRULE:"):
            rrule = schedule_expr
        else:
            rrule = f"RRULE:{schedule_expr}"
        return f"DTSTART:{dtstart}\n{rrule}"

    @staticmethod
    def _rrule_has_dtstart(schedule_expr: str) -> bool:
        return any(
            line.strip().upper().startswith("DTSTART")
            for line in schedule_expr.splitlines()
        )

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

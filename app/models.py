from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any


class JobStatus(StrEnum):
    PENDING = "pending"
    BLOCKED = "blocked"
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class RecurringStatus(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"
    CANCELLED = "cancelled"


class ScheduleType(StrEnum):
    CRON = "cron"
    RRULE = "rrule"


class MisfirePolicy(StrEnum):
    SKIP = "skip"
    LATEST_ONLY = "latest_only"
    CATCH_UP = "catch_up"


class OverlapPolicy(StrEnum):
    ALLOW = "allow"
    SKIP = "skip"
    QUEUE = "queue"


class TriggerStatus(StrEnum):
    COMPLETED = "completed"
    FAILED = "failed"
    ANY = "any"


@dataclass(frozen=True)
class Job:
    id: int
    description: str
    scheduled_at: datetime
    bucket_start: datetime
    status: JobStatus
    attempts: int
    max_attempts: int
    created_at: datetime
    updated_at: datetime
    idempotency_key: str | None = None
    recurring_job_id: int | None = None
    result: str | None = None
    error: str | None = None
    cancel_requested: bool = False
    locked_by: str | None = None
    lease_expires_at: datetime | None = None
    enqueued_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    cancelled_at: datetime | None = None


@dataclass(frozen=True)
class RecurringJob:
    id: int
    description: str
    schedule_type: ScheduleType
    schedule_expr: str
    timezone: str
    next_run_at: datetime
    status: RecurringStatus
    misfire_policy: MisfirePolicy
    overlap_policy: OverlapPolicy
    created_at: datetime
    updated_at: datetime
    last_materialized_at: datetime | None = None


@dataclass(frozen=True)
class JobDependency:
    id: int
    parent_job_id: int
    child_job_id: int
    trigger_status: TriggerStatus
    created_at: datetime


@dataclass(frozen=True)
class JobEvent:
    id: int
    event_type: str
    payload: dict[str, Any]
    created_at: datetime
    job_id: int | None = None
    recurring_job_id: int | None = None

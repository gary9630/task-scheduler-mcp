from typing import Any

from app.time_utils import format_utc


JOB_STATUSES = ["pending", "blocked", "queued", "running", "completed", "failed", "cancelled"]


TASK_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "description": {"type": "string"},
        "scheduled_at": {"type": "string", "format": "date-time"},
        "idempotency_key": {"type": "string"},
        "depends_on": {
            "type": "array",
            "items": {"type": "integer", "minimum": 1},
        },
    },
    "required": ["description", "scheduled_at"],
}

TASK_LIST_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {"type": "string", "enum": JOB_STATUSES},
        "recurring_job_id": {"type": "integer", "minimum": 1},
        "limit": {"type": "integer", "minimum": 0},
        "offset": {"type": "integer", "minimum": 0},
    },
}

TASK_STATUS_SCHEMA = {
    "type": "object",
    "properties": {"job_id": {"type": "integer", "minimum": 1}},
    "required": ["job_id"],
}

TASK_CANCEL_SCHEMA = {
    "type": "object",
    "properties": {
        "job_id": {"type": "integer", "minimum": 1},
        "reason": {"type": "string"},
    },
    "required": ["job_id"],
}

RECURRING_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "description": {"type": "string"},
        "schedule_type": {"type": "string", "enum": ["cron", "rrule"]},
        "schedule_expr": {"type": "string"},
        "timezone": {"type": "string"},
        "misfire_policy": {"type": "string", "enum": ["skip", "latest_only", "catch_up"]},
        "overlap_policy": {"type": "string", "enum": ["allow", "skip", "queue"]},
    },
    "required": ["description", "schedule_type", "schedule_expr", "timezone"],
}

RECURRING_ID_SCHEMA = {
    "type": "object",
    "properties": {"recurring_job_id": {"type": "integer", "minimum": 1}},
    "required": ["recurring_job_id"],
}

RECURRING_CANCEL_SCHEMA = {
    "type": "object",
    "properties": {
        "recurring_job_id": {"type": "integer", "minimum": 1},
        "cancel_pending_occurrences": {"type": "boolean"},
    },
    "required": ["recurring_job_id"],
}

DEPENDENCY_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "parent_job_id": {"type": "integer", "minimum": 1},
        "child_job_id": {"type": "integer", "minimum": 1},
        "trigger_status": {"type": "string", "enum": ["completed", "failed", "any"]},
    },
    "required": ["parent_job_id", "child_job_id"],
}

DEPENDENCY_LIST_SCHEMA = {
    "type": "object",
    "properties": {"job_id": {"type": "integer", "minimum": 1}},
    "required": ["job_id"],
}


def _enum_value(value: Any) -> Any:
    return getattr(value, "value", value)


def _format_optional(dt) -> str | None:
    if dt is None:
        return None
    return format_utc(dt)


def job_to_dict(job) -> dict[str, Any]:
    return {
        "job_id": job.id,
        "description": job.description,
        "scheduled_at": format_utc(job.scheduled_at),
        "bucket_start": format_utc(job.bucket_start),
        "status": _enum_value(job.status),
        "attempts": job.attempts,
        "max_attempts": job.max_attempts,
        "idempotency_key": job.idempotency_key,
        "recurring_job_id": job.recurring_job_id,
        "result": job.result,
        "error": job.error,
        "cancel_requested": job.cancel_requested,
        "locked_by": job.locked_by,
        "created_at": format_utc(job.created_at),
        "updated_at": format_utc(job.updated_at),
        "lease_expires_at": _format_optional(job.lease_expires_at),
        "enqueued_at": _format_optional(job.enqueued_at),
        "started_at": _format_optional(job.started_at),
        "completed_at": _format_optional(job.completed_at),
        "cancelled_at": _format_optional(job.cancelled_at),
    }


def recurring_to_dict(recurring_job) -> dict[str, Any]:
    return {
        "recurring_job_id": recurring_job.id,
        "description": recurring_job.description,
        "schedule_type": _enum_value(recurring_job.schedule_type),
        "schedule_expr": recurring_job.schedule_expr,
        "timezone": recurring_job.timezone,
        "next_run_at": format_utc(recurring_job.next_run_at),
        "status": _enum_value(recurring_job.status),
        "misfire_policy": _enum_value(recurring_job.misfire_policy),
        "overlap_policy": _enum_value(recurring_job.overlap_policy),
        "last_materialized_at": _format_optional(recurring_job.last_materialized_at),
        "created_at": format_utc(recurring_job.created_at),
        "updated_at": format_utc(recurring_job.updated_at),
    }


def dependency_to_dict(dependency) -> dict[str, Any]:
    return {
        "dependency_id": dependency.id,
        "parent_job_id": dependency.parent_job_id,
        "child_job_id": dependency.child_job_id,
        "trigger_status": _enum_value(dependency.trigger_status),
        "created_at": format_utc(dependency.created_at),
    }


def event_to_dict(event) -> dict[str, Any]:
    return {
        "event_id": event.id,
        "job_id": event.job_id,
        "recurring_job_id": event.recurring_job_id,
        "event_type": event.event_type,
        "payload": event.payload,
        "created_at": format_utc(event.created_at),
    }

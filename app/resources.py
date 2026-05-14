from typing import Any

from app.errors import NotFoundError, ValidationError
from app.schemas import dependency_to_dict, event_to_dict, job_to_dict, recurring_to_dict


async def read_job_resource(services, job_id: int) -> dict[str, Any]:
    job = await services.tasks.get_task(job_id)
    dependencies = await services.dependencies.list_dependencies(job.id)
    serialized = job_to_dict(job)
    serialized["dependencies"] = [
        dependency_to_dict(dependency) for dependency in dependencies
    ]
    return {"job": serialized}


async def read_job_events_resource(services, job_id: int) -> dict[str, Any]:
    job = await services.tasks.get_task(job_id)
    events = await services.events.list_for_job(job_id)
    return {
        "job": job_to_dict(job),
        "events": [event_to_dict(event) for event in events],
        "count": len(events),
    }


async def read_recurring_resource(services, recurring_job_id: int) -> dict[str, Any]:
    recurring = await _get_existing_recurring(services, recurring_job_id)
    return {"recurring_job": recurring_to_dict(recurring)}


async def read_recurring_occurrences_resource(
    services,
    recurring_job_id: int,
    limit=50,
    offset=0,
) -> dict[str, Any]:
    limit = _validate_limit(limit)
    offset = _validate_offset(offset)
    recurring = await _get_existing_recurring(services, recurring_job_id)
    jobs = await services.recurring.recurring_repo.list_occurrences(
        recurring_job_id,
        limit=limit,
        offset=offset,
    )
    return {
        "recurring_job": recurring_to_dict(recurring),
        "jobs": [job_to_dict(job) for job in jobs],
        "count": len(jobs),
        "limit": limit,
        "offset": offset,
    }


async def _get_existing_recurring(services, recurring_job_id: int):
    recurring = await services.recurring.recurring_repo.get_recurring_job(recurring_job_id)
    if recurring is None:
        raise NotFoundError(f"Recurring job {recurring_job_id} was not found")
    return recurring


def _validate_limit(limit: int) -> int:
    if not isinstance(limit, int) or isinstance(limit, bool):
        raise ValidationError("limit must be an integer")
    if limit < 0:
        raise ValidationError("limit must be non-negative")
    return min(limit, 100)


def _validate_offset(offset: int) -> int:
    if not isinstance(offset, int) or isinstance(offset, bool):
        raise ValidationError("offset must be an integer")
    if offset < 0:
        raise ValidationError("offset must be non-negative")
    return offset

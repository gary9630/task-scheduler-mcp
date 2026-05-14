def daily_review(date: str, timezone: str, include_statuses: list[str] | None = None) -> str:
    statuses = ", ".join(include_statuses or ["pending", "failed", "completed"])
    return (
        f"Review my scheduled tasks for {date} in {timezone}.\n\n"
        f"Include statuses: {statuses}.\n\n"
        "Please summarize completed tasks, identify overdue or failed tasks, "
        "and suggest which tasks should be rescheduled. "
        "Do not cancel or modify tasks without confirmation."
    )


def plan_task(request: str, timezone: str | None = None, start_after: str | None = None) -> str:
    parts = [
        "Break the user request into schedulable task proposals.",
        f"Request: {request}",
    ]
    if timezone:
        parts.append(f"Timezone: {timezone}")
    if start_after:
        parts.append(f"Start after: {start_after}")
    parts.append(
        "For each proposal include description, scheduled_at, dependencies, and recurrence if useful. "
        "Do not create tasks yet. Ask for confirmation first."
    )
    return "\n".join(parts)

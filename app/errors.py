class SchedulerError(Exception):
    """Base exception for scheduler domain errors."""


class ValidationError(SchedulerError):
    """Raised when user input is invalid."""


class NotFoundError(SchedulerError):
    """Raised when an entity cannot be found."""


class ConflictError(SchedulerError):
    """Raised when a requested state change conflicts with current state."""

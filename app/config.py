from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    database_url: str
    watch_interval_seconds: float = 2.0
    watch_batch_size: int = 100
    worker_count: int = 1
    execution_delay_seconds: float = 2.0
    worker_lease_seconds: int = 60
    log_level: str = "INFO"


def _float_env(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))


def _int_env(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def load_settings() -> Settings:
    database_url = os.getenv("SCHEDULER_DATABASE_URL")
    if not database_url:
        raise RuntimeError("SCHEDULER_DATABASE_URL is required")

    return Settings(
        database_url=database_url,
        watch_interval_seconds=_float_env("SCHEDULER_WATCH_INTERVAL_SECONDS", 2.0),
        watch_batch_size=_int_env("SCHEDULER_WATCH_BATCH_SIZE", 100),
        worker_count=_int_env("SCHEDULER_WORKER_COUNT", 1),
        execution_delay_seconds=_float_env("SCHEDULER_EXECUTION_DELAY_SECONDS", 2.0),
        worker_lease_seconds=_int_env("SCHEDULER_WORKER_LEASE_SECONDS", 60),
        log_level=os.getenv("SCHEDULER_LOG_LEVEL", "INFO"),
    )

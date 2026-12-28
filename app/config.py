from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    db_path: str = "jobs.db"
    max_concurrent_per_client: int = 2
    rate_limit_per_minute: int = 10
    rate_limit_window_seconds: float = 60.0
    max_retries: int = 3
    retry_base_delay_seconds: float = 1.0
    min_job_duration_seconds: float = 1.0
    max_job_duration_seconds: float = 5.0
    failure_probability: float = 0.2
    worker_count: int = 8
    poll_interval_seconds: float = 0.1

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            db_path=os.getenv("JOB_QUEUE_DB_PATH", cls.db_path),
            max_concurrent_per_client=int(
                os.getenv("JOB_QUEUE_MAX_CONCURRENT_PER_CLIENT", cls.max_concurrent_per_client)
            ),
            rate_limit_per_minute=int(
                os.getenv("JOB_QUEUE_RATE_LIMIT_PER_MINUTE", cls.rate_limit_per_minute)
            ),
            rate_limit_window_seconds=float(
                os.getenv("JOB_QUEUE_RATE_LIMIT_WINDOW_SECONDS", cls.rate_limit_window_seconds)
            ),
            max_retries=int(os.getenv("JOB_QUEUE_MAX_RETRIES", cls.max_retries)),
            retry_base_delay_seconds=float(
                os.getenv("JOB_QUEUE_RETRY_BASE_DELAY_SECONDS", cls.retry_base_delay_seconds)
            ),
            min_job_duration_seconds=float(
                os.getenv("JOB_QUEUE_MIN_DURATION_SECONDS", cls.min_job_duration_seconds)
            ),
            max_job_duration_seconds=float(
                os.getenv("JOB_QUEUE_MAX_DURATION_SECONDS", cls.max_job_duration_seconds)
            ),
            failure_probability=float(
                os.getenv("JOB_QUEUE_FAILURE_PROBABILITY", cls.failure_probability)
            ),
            worker_count=int(os.getenv("JOB_QUEUE_WORKER_COUNT", cls.worker_count)),
            poll_interval_seconds=float(
                os.getenv("JOB_QUEUE_POLL_INTERVAL_SECONDS", cls.poll_interval_seconds)
            ),
        )

from __future__ import annotations

import asyncio
import logging
import random
from typing import Awaitable, Callable

from app.models import JobRecord
from app.store import JobStore

logger = logging.getLogger(__name__)

JobRunner = Callable[[JobRecord], Awaitable[None]]


def make_default_runner(
    *,
    min_duration_seconds: float = 1.0,
    max_duration_seconds: float = 5.0,
    failure_probability: float = 0.2,
    rng: random.Random | None = None,
) -> JobRunner:
    """Default job runner: sleeps 1-5s and fails 20% of the time."""
    random_source = rng or random.Random()

    async def _run(job: JobRecord) -> None:
        duration = random_source.uniform(min_duration_seconds, max_duration_seconds)
        await asyncio.sleep(duration)
        if random_source.random() < failure_probability:
            raise RuntimeError(
                f"Simulated failure for job {job.id} on attempt {job.attempts}"
            )

    return _run


class WorkerPool:
    """Async background worker pool polling SQLite and executing jobs."""

    def __init__(
        self,
        store: JobStore,
        *,
        runner: JobRunner,
        worker_count: int = 8,
        poll_interval_seconds: float = 0.1,
        retry_base_delay_seconds: float = 1.0,
    ) -> None:
        self._store = store
        self._runner = runner
        self._worker_count = worker_count
        self._poll_interval_seconds = poll_interval_seconds
        self._retry_base_delay_seconds = retry_base_delay_seconds
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    def notify(self) -> None:
        """Wake idle workers immediately when a new job is enqueued."""
        self._wake_event.set()

    async def start(self) -> None:
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._worker_loop(i), name=f"job-worker-{i}")
            for i in range(self._worker_count)
        ]

    async def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        self._wake_event.set()
        if not self._tasks:
            return

        done, pending = await asyncio.wait(self._tasks, timeout=timeout)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()

    async def _worker_loop(self, worker_id: int) -> None:
        while not self._stop_event.is_set():
            self._wake_event.clear()
            job = self._store.claim_next_job()
            if job is None:
                try:
                    await asyncio.wait_for(
                        self._wake_event.wait(),
                        timeout=self._poll_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    pass
                continue

            # Wake another worker immediately in case more jobs are queued.
            self._wake_event.set()

            try:
                await self._runner(job)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                new_status, delay = self._store.mark_failed_attempt(
                    job.id,
                    str(exc),
                    retry_base_delay_seconds=self._retry_base_delay_seconds,
                )
                logger.info(
                    "Worker %d: job %s attempt %d failed (%s); status=%s delay=%s",
                    worker_id,
                    job.id,
                    job.attempts,
                    exc,
                    new_status.value,
                    f"{delay:.2f}s" if delay is not None else "none",
                )
            else:
                self._store.mark_done(job.id)
                logger.info(
                    "Worker %d: job %s completed on attempt %d",
                    worker_id,
                    job.id,
                    job.attempts,
                )
            finally:
                # Another queued job for the same client may now be eligible to run.
                self._wake_event.set()

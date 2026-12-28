from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

from app.models import JobRecord, JobStatus


class RateLimitExceededError(Exception):
    def __init__(
        self,
        client_id: str,
        limit: int,
        window_seconds: float,
        retry_after_seconds: float,
    ) -> None:
        self.client_id = client_id
        self.limit = limit
        self.window_seconds = window_seconds
        self.retry_after_seconds = retry_after_seconds
        super().__init__(
            f"Rate limit exceeded for client '{client_id}': "
            f"maximum {limit} jobs per {int(window_seconds)} seconds. "
            f"Retry after {retry_after_seconds:.1f}s."
        )


class JobStore:
    """SQLite-backed job queue and sliding-window rate limiter."""

    def __init__(
        self,
        db_path: str,
        *,
        max_concurrent_per_client: int = 2,
        rate_limit_per_minute: int = 10,
        rate_limit_window_seconds: float = 60.0,
        max_retries: int = 3,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._db_path = db_path
        self._max_concurrent_per_client = max_concurrent_per_client
        self._rate_limit_per_minute = rate_limit_per_minute
        self._rate_limit_window_seconds = rate_limit_window_seconds
        self._max_retries = max_retries
        self._clock = clock
        self._lock = threading.Lock()

        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)

        self._conn = sqlite3.connect(
            db_path,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    client_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    next_run_at REAL NOT NULL,
                    last_error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_jobs_claim
                    ON jobs (status, next_run_at, created_at);

                CREATE INDEX IF NOT EXISTS idx_jobs_client_status
                    ON jobs (client_id, status);

                CREATE TABLE IF NOT EXISTS submission_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    client_id TEXT NOT NULL,
                    submitted_at REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_submission_log_client_time
                    ON submission_log (client_id, submitted_at);
                """
            )

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def recover_orphaned_jobs(self) -> int:
        """Re-queue jobs left in 'running' state after an unclean shutdown."""
        now = self._clock()
        with self._transaction() as conn:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    attempts = MAX(0, attempts - 1),
                    next_run_at = ?,
                    updated_at = ?
                WHERE status = ?
                """,
                (JobStatus.QUEUED.value, now, now, JobStatus.RUNNING.value),
            )
            return cursor.rowcount

    def enqueue_job(self, client_id: str, payload: dict[str, Any]) -> JobRecord:
        now = self._clock()
        window_start = now - self._rate_limit_window_seconds
        job_id = str(uuid.uuid4())
        payload_json = json.dumps(payload)

        with self._transaction() as conn:
            conn.execute(
                "DELETE FROM submission_log WHERE client_id = ? AND submitted_at <= ?",
                (client_id, window_start),
            )
            rows = conn.execute(
                """
                SELECT submitted_at
                FROM submission_log
                WHERE client_id = ? AND submitted_at > ?
                ORDER BY submitted_at ASC
                """,
                (client_id, window_start),
            ).fetchall()

            if len(rows) >= self._rate_limit_per_minute:
                oldest = float(rows[0]["submitted_at"])
                retry_after = max(0.0, (oldest + self._rate_limit_window_seconds) - now)
                raise RateLimitExceededError(
                    client_id=client_id,
                    limit=self._rate_limit_per_minute,
                    window_seconds=self._rate_limit_window_seconds,
                    retry_after_seconds=retry_after,
                )

            conn.execute(
                "INSERT INTO submission_log (client_id, submitted_at) VALUES (?, ?)",
                (client_id, now),
            )
            conn.execute(
                """
                INSERT INTO jobs (
                    id, client_id, payload, status, attempts, max_retries,
                    next_run_at, last_error, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, 0, ?, ?, NULL, ?, ?)
                """,
                (
                    job_id,
                    client_id,
                    payload_json,
                    JobStatus.QUEUED.value,
                    self._max_retries,
                    now,
                    now,
                    now,
                ),
            )

        return JobRecord(
            id=job_id,
            client_id=client_id,
            payload=payload,
            status=JobStatus.QUEUED,
            attempts=0,
            max_retries=self._max_retries,
            next_run_at=now,
            last_error=None,
            created_at=now,
            updated_at=now,
        )

    def get_job(self, job_id: str) -> JobRecord | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT id, client_id, payload, status, attempts, max_retries,
                       next_run_at, last_error, created_at, updated_at
                FROM jobs
                WHERE id = ?
                """,
                (job_id,),
            ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def claim_next_job(self) -> JobRecord | None:
        """Atomically claim the next due job respecting per-client concurrency."""
        now = self._clock()
        with self._transaction() as conn:
            row = conn.execute(
                """
                SELECT id, client_id, payload, status, attempts, max_retries,
                       next_run_at, last_error, created_at, updated_at
                FROM jobs
                WHERE status = ?
                  AND next_run_at <= ?
                  AND (
                      SELECT COUNT(*)
                      FROM jobs AS running_jobs
                      WHERE running_jobs.client_id = jobs.client_id
                        AND running_jobs.status = ?
                  ) < ?
                ORDER BY next_run_at ASC, created_at ASC
                LIMIT 1
                """,
                (
                    JobStatus.QUEUED.value,
                    now,
                    JobStatus.RUNNING.value,
                    self._max_concurrent_per_client,
                ),
            ).fetchone()

            if row is None:
                return None

            new_attempts = int(row["attempts"]) + 1
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, attempts = ?, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.RUNNING.value, new_attempts, now, row["id"]),
            )

            return JobRecord(
                id=str(row["id"]),
                client_id=str(row["client_id"]),
                payload=json.loads(str(row["payload"])),
                status=JobStatus.RUNNING,
                attempts=new_attempts,
                max_retries=int(row["max_retries"]),
                next_run_at=float(row["next_run_at"]),
                last_error=row["last_error"],
                created_at=float(row["created_at"]),
                updated_at=now,
            )

    def mark_done(self, job_id: str) -> None:
        now = self._clock()
        with self._transaction() as conn:
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, last_error = NULL, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.DONE.value, now, job_id),
            )

    def mark_failed_attempt(
        self,
        job_id: str,
        error_message: str,
        *,
        retry_base_delay_seconds: float,
    ) -> tuple[JobStatus, float | None]:
        """Re-queue with exponential backoff if retries remain, else mark failed."""
        now = self._clock()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT attempts, max_retries FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                return JobStatus.FAILED, None

            attempts = int(row["attempts"])
            max_retries = int(row["max_retries"])
            retries_used = attempts - 1

            if retries_used < max_retries:
                delay = retry_base_delay_seconds * (2**retries_used)
                next_run_at = now + delay
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = ?, next_run_at = ?, last_error = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (
                        JobStatus.QUEUED.value,
                        next_run_at,
                        error_message,
                        now,
                        job_id,
                    ),
                )
                return JobStatus.QUEUED, delay

            conn.execute(
                """
                UPDATE jobs
                SET status = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.FAILED.value, error_message, now, job_id),
            )
            return JobStatus.FAILED, None

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> JobRecord:
        return JobRecord(
            id=str(row["id"]),
            client_id=str(row["client_id"]),
            payload=json.loads(str(row["payload"])),
            status=JobStatus(str(row["status"])),
            attempts=int(row["attempts"]),
            max_retries=int(row["max_retries"]),
            next_run_at=float(row["next_run_at"]),
            last_error=row["last_error"],
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )

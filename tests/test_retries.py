from __future__ import annotations

import time
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.models import JobRecord, JobStatus
from app.store import JobStore
from tests.test_api import wait_for_status
from tests.test_limits import FakeClock


def test_store_retry_schedule_has_exact_growing_delays(tmp_path: Path) -> None:
    clock = FakeClock(5_000.0)
    store = JobStore(
        str(tmp_path / "retry_store.db"),
        max_retries=3,
        clock=clock,
    )
    try:
        job = store.enqueue_job("client-retry", {"work": 1})

        observed_delays: list[float] = []
        for expected_attempt in (1, 2, 3):
            claimed = store.claim_next_job()
            assert claimed is not None
            assert claimed.id == job.id
            assert claimed.attempts == expected_attempt

            status, delay = store.mark_failed_attempt(
                job.id,
                f"fail #{expected_attempt}",
                retry_base_delay_seconds=1.0,
            )
            assert status == JobStatus.QUEUED
            assert delay is not None
            observed_delays.append(delay)

            # Should not be claimable before backoff delay elapses.
            assert store.claim_next_job() is None
            clock.advance(delay - 0.1)
            assert store.claim_next_job() is None
            clock.advance(0.1)

        # Exact exponential backoff: 1s, 2s, 4s
        assert observed_delays == [1.0, 2.0, 4.0]

        # 4th attempt (3rd retry) fails -> terminal FAILED status.
        final_claim = store.claim_next_job()
        assert final_claim is not None
        assert final_claim.attempts == 4
        final_status, final_delay = store.mark_failed_attempt(
            job.id,
            "fail #4",
            retry_base_delay_seconds=1.0,
        )
        assert final_status == JobStatus.FAILED
        assert final_delay is None
        assert store.claim_next_job() is None

        saved = store.get_job(job.id)
        assert saved is not None
        assert saved.status == JobStatus.FAILED
        assert saved.attempts == 4
        assert saved.last_error == "fail #4"
    finally:
        store.close()


def test_end_to_end_retries_3_times_with_growing_delay_then_fails(tmp_path: Path) -> None:
    attempt_timestamps: list[float] = []

    async def always_failing_runner(job: JobRecord) -> None:
        attempt_timestamps.append(time.monotonic())
        raise RuntimeError(f"boom on attempt {job.attempts}")

    settings = Settings(
        db_path=str(tmp_path / "retry_e2e.db"),
        max_retries=3,
        retry_base_delay_seconds=0.06,
        worker_count=2,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=always_failing_runner)

    with TestClient(app) as client:
        resp = client.post("/jobs", json={"client_id": "client-x", "payload": {}})
        assert resp.status_code == 202
        job_id = resp.json()["id"]

        final = wait_for_status(client, job_id, {"done", "failed"}, timeout=5.0)
        assert final["status"] == "failed"
        assert final["attempts"] == 4
        assert "boom on attempt 4" in final["last_error"]

    assert len(attempt_timestamps) == 4
    gap1 = attempt_timestamps[1] - attempt_timestamps[0]
    gap2 = attempt_timestamps[2] - attempt_timestamps[1]
    gap3 = attempt_timestamps[3] - attempt_timestamps[2]
    assert gap1 >= 0.05
    assert gap2 >= 0.10
    assert gap3 >= 0.20
    assert gap3 > gap2 > gap1


def test_job_recovers_when_retry_succeeds(tmp_path: Path) -> None:
    attempts_seen: list[int] = []

    async def flaky_runner(job: JobRecord) -> None:
        attempts_seen.append(job.attempts)
        if job.attempts < 3:
            raise RuntimeError(f"transient error #{job.attempts}")

    settings = Settings(
        db_path=str(tmp_path / "retry_recover.db"),
        max_retries=3,
        retry_base_delay_seconds=0.03,
        worker_count=2,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=flaky_runner)

    with TestClient(app) as client:
        resp = client.post("/jobs", json={"client_id": "client-flaky", "payload": {}})
        assert resp.status_code == 202
        job_id = resp.json()["id"]

        final = wait_for_status(client, job_id, {"done", "failed"}, timeout=5.0)
        assert final["status"] == "done"
        assert final["attempts"] == 3
        assert final["last_error"] is None

    assert attempts_seen == [1, 2, 3]

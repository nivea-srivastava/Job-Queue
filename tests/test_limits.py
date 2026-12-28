from __future__ import annotations

import asyncio
import threading
import time
from collections import defaultdict
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.models import JobRecord
from tests.test_api import wait_for_status


class FakeClock:
    def __init__(self, start: float = 1_000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_rate_limit_10_jobs_per_minute_per_client(tmp_path: Path) -> None:
    clock = FakeClock(1_000.0)

    async def noop_runner(_job: JobRecord) -> None:
        await asyncio.sleep(0.005)

    settings = Settings(
        db_path=str(tmp_path / "rate_limit.db"),
        rate_limit_per_minute=10,
        rate_limit_window_seconds=60.0,
        worker_count=2,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=noop_runner, clock=clock)

    with TestClient(app) as client:
        # First 10 submissions for client-a succeed.
        for i in range(10):
            resp = client.post(
                "/jobs",
                json={"client_id": "client-a", "payload": {"seq": i}},
            )
            assert resp.status_code == 202, f"Expected 202 on job {i}, got {resp.text}"

        # 11th submission within 60 seconds is rejected with 429 and Retry-After.
        rejected = client.post(
            "/jobs",
            json={"client_id": "client-a", "payload": {"seq": 10}},
        )
        assert rejected.status_code == 429
        assert "Retry-After" in rejected.headers
        body = rejected.json()
        assert "Rate limit exceeded" in body["detail"]
        assert body["client_id"] == "client-a"
        assert body["limit"] == 10

        # Another client is unaffected by client-a's rate limit.
        other = client.post(
            "/jobs",
            json={"client_id": "client-b", "payload": {"seq": 0}},
        )
        assert other.status_code == 202

        # At t + 59s, client-a is still rate limited.
        clock.advance(59.0)
        still_rejected = client.post(
            "/jobs",
            json={"client_id": "client-a", "payload": {"seq": 11}},
        )
        assert still_rejected.status_code == 429

        # Once the 60s sliding window passes, client-a can submit again.
        clock.advance(2.0)
        accepted_again = client.post(
            "/jobs",
            json={"client_id": "client-a", "payload": {"seq": 12}},
        )
        assert accepted_again.status_code == 202


def test_concurrency_limit_max_2_running_per_client(tmp_path: Path) -> None:
    lock = threading.Lock()
    active_by_client: dict[str, int] = defaultdict(int)
    max_by_client: dict[str, int] = defaultdict(int)
    active_total = 0
    max_total = 0

    async def tracked_runner(job: JobRecord) -> None:
        nonlocal active_total, max_total
        with lock:
            active_by_client[job.client_id] += 1
            if active_by_client[job.client_id] > max_by_client[job.client_id]:
                max_by_client[job.client_id] = active_by_client[job.client_id]
            active_total += 1
            if active_total > max_total:
                max_total = active_total

        try:
            await asyncio.sleep(0.15)
        finally:
            with lock:
                active_by_client[job.client_id] -= 1
                active_total -= 1

    settings = Settings(
        db_path=str(tmp_path / "concurrency.db"),
        max_concurrent_per_client=2,
        rate_limit_per_minute=10,
        worker_count=8,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=tracked_runner)

    with TestClient(app) as client:
        job_ids: list[str] = []
        # Submit 6 jobs for client-a and 4 jobs for client-b.
        for i in range(6):
            r = client.post("/jobs", json={"client_id": "client-a", "payload": {"i": i}})
            assert r.status_code == 202
            job_ids.append(r.json()["id"])
        for i in range(4):
            r = client.post("/jobs", json={"client_id": "client-b", "payload": {"i": i}})
            assert r.status_code == 202
            job_ids.append(r.json()["id"])

        for job_id in job_ids:
            final = wait_for_status(client, job_id, {"done", "failed"}, timeout=10.0)
            assert final["status"] == "done"

    assert max_by_client["client-a"] == 2
    assert max_by_client["client-b"] == 2
    # Both clients ran in parallel, proving the cap is per-client rather than global.
    assert max_total >= 3

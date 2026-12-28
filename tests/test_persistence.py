from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.models import JobRecord, JobStatus
from app.store import JobStore
from tests.test_api import wait_for_status
from tests.test_limits import FakeClock


def test_queued_and_orphaned_running_jobs_survive_restart(tmp_path: Path) -> None:
    db_path = str(tmp_path / "restart.db")

    # Simulate a previous process that enqueued two jobs, started running one,
    # and crashed before either finished.
    initial_store = JobStore(db_path)
    queued_job = initial_store.enqueue_job("client-r", {"kind": "queued"})
    running_job = initial_store.enqueue_job("client-r", {"kind": "running"})
    claimed = initial_store.claim_next_job()
    assert claimed is not None
    assert claimed.status == JobStatus.RUNNING
    orphaned_id = claimed.id
    still_queued_id = running_job.id if orphaned_id == queued_job.id else queued_job.id
    initial_store.close()

    # Restart a fresh app instance pointing at the same SQLite database.
    executed: list[str] = []

    async def fast_runner(job: JobRecord) -> None:
        executed.append(job.id)
        await asyncio.sleep(0.01)

    settings = Settings(
        db_path=db_path,
        worker_count=2,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=fast_runner)

    with TestClient(app) as client:
        done_orphaned = wait_for_status(client, orphaned_id, {"done", "failed"})
        done_queued = wait_for_status(client, still_queued_id, {"done", "failed"})

        assert done_orphaned["status"] == "done"
        assert done_orphaned["attempts"] == 1
        assert done_queued["status"] == "done"
        assert done_queued["attempts"] == 1

    assert set(executed) == {orphaned_id, still_queued_id}


def test_rate_limit_window_survives_restart(tmp_path: Path) -> None:
    db_path = str(tmp_path / "restart_rate_limit.db")
    clock = FakeClock(2_000.0)

    async def fast_runner(_job: JobRecord) -> None:
        await asyncio.sleep(0.005)

    settings = Settings(
        db_path=db_path,
        rate_limit_per_minute=10,
        rate_limit_window_seconds=60.0,
        worker_count=2,
        poll_interval_seconds=0.01,
    )

    app1 = create_app(settings, runner=fast_runner, clock=clock)
    with TestClient(app1) as client1:
        for i in range(10):
            r = client1.post("/jobs", json={"client_id": "client-persist", "payload": {"i": i}})
            assert r.status_code == 202

    # Service restarts within the same 60-second window.
    clock.advance(10.0)
    app2 = create_app(settings, runner=fast_runner, clock=clock)
    with TestClient(app2) as client2:
        rejected = client2.post(
            "/jobs",
            json={"client_id": "client-persist", "payload": {"i": 10}},
        )
        assert rejected.status_code == 429

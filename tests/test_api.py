from __future__ import annotations

import asyncio
import random
import time
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.models import JobRecord, JobStatus
from app.worker import make_default_runner


def wait_for_status(
    client: TestClient,
    job_id: str,
    target_statuses: set[str],
    timeout: float = 5.0,
) -> dict:
    deadline = time.monotonic() + timeout
    last_body: dict = {}
    while time.monotonic() < deadline:
        resp = client.get(f"/jobs/{job_id}")
        assert resp.status_code == 200
        last_body = resp.json()
        if last_body["status"] in target_statuses:
            return last_body
        time.sleep(0.02)
    raise AssertionError(
        f"Job {job_id} did not reach {target_statuses} within {timeout}s; last={last_body}"
    )


def test_submit_and_complete_job(tmp_path: Path) -> None:
    async def fast_runner(_job: JobRecord) -> None:
        await asyncio.sleep(0.01)

    settings = Settings(
        db_path=str(tmp_path / "api.db"),
        worker_count=2,
        poll_interval_seconds=0.01,
    )
    app = create_app(settings, runner=fast_runner)

    with TestClient(app) as client:
        resp = client.post(
            "/jobs",
            json={"client_id": "acme", "payload": {"task": "send-email", "to": "a@b.com"}},
        )
        assert resp.status_code == 202
        body = resp.json()
        assert "id" in body
        assert body["status"] == "queued"

        final = wait_for_status(client, body["id"], {"done", "failed"})
        assert final["status"] == "done"
        assert final["client_id"] == "acme"
        assert final["attempts"] == 1
        assert final["last_error"] is None


def test_get_unknown_job_returns_404(tmp_path: Path) -> None:
    settings = Settings(db_path=str(tmp_path / "missing.db"), worker_count=1)
    app = create_app(settings)

    with TestClient(app) as client:
        resp = client.get("/jobs/does-not-exist")
        assert resp.status_code == 404


def test_blank_client_id_rejected(tmp_path: Path) -> None:
    settings = Settings(db_path=str(tmp_path / "invalid.db"), worker_count=1)
    app = create_app(settings)

    with TestClient(app) as client:
        resp = client.post("/jobs", json={"client_id": "   ", "payload": {}})
        assert resp.status_code == 422


def test_default_runner_respects_failure_probability() -> None:
    dummy_job = JobRecord(
        id="job-1",
        client_id="c1",
        payload={},
        status=JobStatus.RUNNING,
        attempts=1,
        max_retries=3,
        next_run_at=0.0,
        last_error=None,
        created_at=0.0,
        updated_at=0.0,
    )

    always_fail = make_default_runner(
        min_duration_seconds=0.001,
        max_duration_seconds=0.002,
        failure_probability=1.0,
        rng=random.Random(42),
    )
    always_pass = make_default_runner(
        min_duration_seconds=0.001,
        max_duration_seconds=0.002,
        failure_probability=0.0,
        rng=random.Random(42),
    )

    asyncio.run(always_pass(dummy_job))
    try:
        asyncio.run(always_fail(dummy_job))
        raise AssertionError("Expected default runner with failure_probability=1.0 to fail")
    except RuntimeError as exc:
        assert "Simulated failure" in str(exc)

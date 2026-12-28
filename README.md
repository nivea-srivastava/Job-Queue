# Rate-Limited Job Queue

A small HTTP service built with **Python**, **FastAPI**, and **SQLite** that accepts background jobs, enforces per-client submission rate limits and per-client concurrency limits, retries failed jobs with exponential backoff, and persists state across restarts.

## Features

- `POST /jobs` — accepts `{ "client_id": "...", "payload": { ... } }`, returns `202 Accepted` with `{ "id": "<job_id>", "status": "queued" }`.
- `GET /jobs/{id}` — returns current job status (`queued`, `running`, `done`, or `failed`), attempt count, and last error if any.
- **Per-client submission rate limit**: at most **10 jobs per 60-second sliding window** per `client_id`. Extra submissions receive `429 Too Many Requests` with a `Retry-After` header and a descriptive JSON error body.
- **Per-client concurrency limit**: at most **2 jobs running concurrently** per `client_id` (extra jobs stay `queued` until a slot opens).
- **Simulated execution & retries**: each job sleeps for a random **1–5 seconds** and fails **20%** of the time. Failed jobs are retried up to **3 times** with exponential backoff (`1s`, `2s`, `4s` by default) before transitioning to `failed`.
- **Restart durability**: jobs and submission timestamps are stored in SQLite (WAL mode). On startup, any jobs left in `running` from an unclean shutdown are automatically re-queued.

## Requirements

- Python 3.10+

## Quick Start

### 1. Create a virtual environment and install dependencies

**Windows (PowerShell):**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**macOS / Linux:**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Run the service

```bash
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

The SQLite database file (`jobs.db` by default) is created automatically on startup.

### 3. Try the API

**Submit a job:**
```bash
curl -X POST http://127.0.0.1:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"client_id": "client-1", "payload": {"task": "generate-report"}}'
```

Example response (`202 Accepted`):
```json
{
  "id": "8f2a9c40-6b4e-4d1c-9e4d-9a4e1c2f7b10",
  "status": "queued"
}
```

**Check job status:**
```bash
curl http://127.0.0.1:8000/jobs/8f2a9c40-6b4e-4d1c-9e4d-9a4e1c2f7b10
```

Example response (`200 OK`):
```json
{
  "id": "8f2a9c40-6b4e-4d1c-9e4d-9a4e1c2f7b10",
  "client_id": "client-1",
  "status": "done",
  "attempts": 1,
  "max_retries": 3,
  "last_error": null,
  "created_at": 1735364200.12,
  "updated_at": 1735364203.45
}
```

**Rate limit error (`429 Too Many Requests`):**
```json
{
  "detail": "Rate limit exceeded for client 'client-1': maximum 10 jobs per 60 seconds. Retry after 41.2s.",
  "client_id": "client-1",
  "limit": 10,
  "window_seconds": 60.0,
  "retry_after_seconds": 41.2
}
```

## Running Tests

```bash
pytest -v
```

Test coverage includes:
- `tests/test_api.py` — job submission, completion lifecycle, validation, `404` handling, default runner behavior.
- `tests/test_limits.py` — 10 jobs/min sliding-window rate limit (including `429`, `Retry-After`, per-client isolation, window reset) and max 2 concurrent running jobs per client (while allowing parallel execution across different clients).
- `tests/test_retries.py` — exact exponential retry delays (`1s`, `2s`, `4s`), terminal `failed` after 3 retries (4 total attempts), and recovery when a retry succeeds.
- `tests/test_persistence.py` — recovery of both `queued` and orphaned `running` jobs across restarts, plus rate-limit persistence across restarts.

## Configuration

All settings can be overridden via environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `JOB_QUEUE_DB_PATH` | `jobs.db` | Path to SQLite database file |
| `JOB_QUEUE_MAX_CONCURRENT_PER_CLIENT` | `2` | Max simultaneous `running` jobs per client |
| `JOB_QUEUE_RATE_LIMIT_PER_MINUTE` | `10` | Max job submissions per client per window |
| `JOB_QUEUE_RATE_LIMIT_WINDOW_SECONDS` | `60.0` | Sliding rate-limit window in seconds |
| `JOB_QUEUE_MAX_RETRIES` | `3` | Max retries after the initial attempt |
| `JOB_QUEUE_RETRY_BASE_DELAY_SECONDS` | `1.0` | Base delay for exponential backoff (`base * 2^retry`) |
| `JOB_QUEUE_MIN_DURATION_SECONDS` | `1.0` | Minimum simulated job sleep time |
| `JOB_QUEUE_MAX_DURATION_SECONDS` | `5.0` | Maximum simulated job sleep time |
| `JOB_QUEUE_FAILURE_PROBABILITY` | `0.2` | Simulated job failure probability (`0.0`–`1.0`) |
| `JOB_QUEUE_WORKER_COUNT` | `8` | Number of concurrent background worker tasks |
| `JOB_QUEUE_POLL_INTERVAL_SECONDS` | `0.1` | Idle poll interval for scheduled retries |

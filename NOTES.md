# Implementation Notes

## How I Approached It

I split the service into four small, testable modules with clear boundaries:

1. **`app/store.py` (`JobStore`)**: owns all state in a single SQLite database (WAL mode) with explicit `BEGIN IMMEDIATE` transactions. It handles atomic rate-limit checking + job insertion (`enqueue_job`), atomic job claiming that enforces the per-client concurrency cap (`claim_next_job`), retry backoff scheduling (`mark_failed_attempt`), and crash recovery on startup (`recover_orphaned_jobs`).
2. **`app/worker.py` (`WorkerPool`)**: runs a pool of `asyncio` worker tasks that claim due jobs, invoke an injectable `JobRunner`, and update job state. An `asyncio.Event` wakes idle workers immediately when jobs are submitted or finish, with a short poll fallback (`0.1s`) so delayed retries are picked up promptly.
3. **`app/main.py` (`create_app`)**: wires FastAPI routes (`POST /jobs`, `GET /jobs/{job_id}`, `GET /health`) and lifespan startup/shutdown. Using an app factory with injectable `Settings`, `runner`, and `clock` keeps production behavior realistic (1–5s sleep, 20% failure) while allowing tests to run deterministically in milliseconds without monkeypatching globals.
4. **`tests/`**: verifies the HTTP contract, both limits (10/min sliding window and max 2 concurrent per client), exponential retry behavior (both exact clock-driven schedule and end-to-end timed backoff), and restart recovery.

## Two Decisions I Made (and What I Rejected)

### 1. SQLite (WAL mode) for both job persistence and rate limiting — instead of Redis or an in-memory queue + JSON file
- **Why**: The task asks for a small, self-contained service that runs first time from the README and survives restarts. SQLite ships with Python's standard library (zero external infrastructure to install or boot), supports real ACID transactions (`BEGIN IMMEDIATE`), and keeps job state and `submission_log` timestamps consistent in one atomic commit.
- **What I rejected**:
  - *Redis / Postgres*: Better for multi-node scale, but adds Docker/service setup friction and wasn't justified for a single-node service.
  - *In-memory `asyncio.Queue` + append-only JSON file*: Easy to start, but fragile on partial writes, painful to compact, and forces you to rebuild concurrency and retry scheduling indexes on every startup.

### 2. Enforcing the per-client concurrency cap inside SQLite's `claim_next_job()` query — instead of in-memory per-client semaphores
- **Why**: Computing the running count directly in the `BEGIN IMMEDIATE` claim transaction (`SELECT COUNT(*) FROM jobs WHERE client_id = jobs.client_id AND status = 'running' < 2`) makes the database the single source of truth. There is no possibility of in-memory semaphore counts drifting out of sync with DB status after exceptions, cancellations, or restarts.
- **What I rejected**:
  - *In-memory `dict[str, asyncio.Semaphore(2)]`*: Fast, but introduces a second source of truth that must be carefully initialized on restart, cleaned up for idle clients to avoid memory leaks, and kept in sync with retry transitions.

## One Thing That Is Wrong or Unfinished

Two closely related limitations in `app/store.py` are worth calling out directly:

1. **Synchronous `sqlite3` calls on the `asyncio` event loop**: `JobStore` uses Python's blocking `sqlite3` driver guarded by a `threading.Lock`, called directly inside async FastAPI handlers and worker coroutines. For a single-process service with indexed sub-millisecond queries this is fine, but under heavy write contention or slow disk I/O it will momentarily stall the event loop (affecting concurrent HTTP requests and worker heartbeats).
2. **Single-process startup recovery**: `recover_orphaned_jobs()` blindly resets *every* row in `status = 'running'` back to `queued` on startup. That is correct when one process restarts after a crash, but it means you cannot safely run two instances of this service against the same SQLite file — the second instance starting up would re-queue jobs actively running in the first instance. Also, decrementing `attempts` on crash recovery avoids penalizing a job for a process crash, but means a poison-pill job that crashes the worker process itself could loop indefinitely.

## What I Would Do With Another Day

- **Leases & heartbeats instead of blind startup recovery**: Add `locked_by` and `lease_expires_at` columns so workers renew leases while executing, and a sweeper re-queues only expired leases. This would make multi-worker / multi-instance deployments safe and let us bound crash-looping jobs separately from normal retries.
- **Non-blocking DB access (or Postgres)**: Offload SQLite operations via `asyncio.to_thread` (or move to Postgres with `SELECT ... FOR UPDATE SKIP LOCKED` if horizontal scaling is needed) so DB I/O never blocks the event loop.
- **Retry jitter and fairer scheduling**: Add small jitter to exponential backoff to avoid thundering herds, and replace strict `ORDER BY next_run_at, created_at` with round-robin / fair queuing across clients so one noisy client with 10 queued jobs doesn't starve other clients when the global worker pool is saturated.
- **Idempotency keys & observability**: Support an optional `Idempotency-Key` header on `POST /jobs` so clients can safely retry timed-out submissions without double-enqueueing, plus structured JSON logs, Prometheus metrics (queue depth, job latency, 429 rate), and a `GET /jobs` listing/filtering endpoint.

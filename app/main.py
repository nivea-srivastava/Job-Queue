from __future__ import annotations

import logging
import math
import time
from contextlib import asynccontextmanager
from typing import Callable

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse

from app.config import Settings
from app.models import CreateJobRequest, CreateJobResponse, JobStatusResponse
from app.store import JobStore, RateLimitExceededError
from app.worker import JobRunner, WorkerPool, make_default_runner

logger = logging.getLogger(__name__)


def create_app(
    settings: Settings | None = None,
    *,
    runner: JobRunner | None = None,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    cfg = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = JobStore(
            db_path=cfg.db_path,
            max_concurrent_per_client=cfg.max_concurrent_per_client,
            rate_limit_per_minute=cfg.rate_limit_per_minute,
            rate_limit_window_seconds=cfg.rate_limit_window_seconds,
            max_retries=cfg.max_retries,
            clock=clock,
        )
        job_runner = runner or make_default_runner(
            min_duration_seconds=cfg.min_job_duration_seconds,
            max_duration_seconds=cfg.max_job_duration_seconds,
            failure_probability=cfg.failure_probability,
        )
        worker_pool = WorkerPool(
            store,
            runner=job_runner,
            worker_count=cfg.worker_count,
            poll_interval_seconds=cfg.poll_interval_seconds,
            retry_base_delay_seconds=cfg.retry_base_delay_seconds,
        )
        app.state.store = store
        app.state.worker_pool = worker_pool
        app.state.settings = cfg

        recovered = store.recover_orphaned_jobs()
        if recovered:
            logger.info("Recovered %d orphaned running job(s) back to queued", recovered)
        await worker_pool.start()
        try:
            yield
        finally:
            await worker_pool.stop()
            store.close()

    app = FastAPI(
        title="Rate-Limited Job Queue",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(
        "/jobs",
        response_model=CreateJobResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def create_job(payload_req: CreateJobRequest, request: Request):
        store: JobStore = request.app.state.store
        worker_pool: WorkerPool = request.app.state.worker_pool
        try:
            record = store.enqueue_job(
                client_id=payload_req.client_id,
                payload=payload_req.payload,
            )
        except RateLimitExceededError as exc:
            retry_after = max(1, math.ceil(exc.retry_after_seconds))
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": str(exc),
                    "client_id": exc.client_id,
                    "limit": exc.limit,
                    "window_seconds": exc.window_seconds,
                    "retry_after_seconds": round(exc.retry_after_seconds, 2),
                },
                headers={"Retry-After": str(retry_after)},
            )

        worker_pool.notify()
        return CreateJobResponse(id=record.id, status=record.status)

    @app.get("/jobs/{job_id}", response_model=JobStatusResponse)
    async def get_job(job_id: str, request: Request) -> JobStatusResponse:
        store: JobStore = request.app.state.store
        record = store.get_job(job_id)
        if record is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job '{job_id}' not found",
            )
        return JobStatusResponse.from_record(record)

    return app


app = create_app()

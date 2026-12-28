from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator


class JobStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"


@dataclass(frozen=True)
class JobRecord:
    id: str
    client_id: str
    payload: dict[str, Any]
    status: JobStatus
    attempts: int
    max_retries: int
    next_run_at: float
    last_error: str | None
    created_at: float
    updated_at: float


class CreateJobRequest(BaseModel):
    client_id: str = Field(..., min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("client_id")
    @classmethod
    def strip_and_validate_client_id(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("client_id must not be empty or whitespace")
        return cleaned


class CreateJobResponse(BaseModel):
    id: str
    status: JobStatus


class JobStatusResponse(BaseModel):
    id: str
    client_id: str
    status: JobStatus
    attempts: int
    max_retries: int
    last_error: str | None = None
    created_at: float
    updated_at: float

    @classmethod
    def from_record(cls, record: JobRecord) -> JobStatusResponse:
        return cls(
            id=record.id,
            client_id=record.client_id,
            status=record.status,
            attempts=record.attempts,
            max_retries=record.max_retries,
            last_error=record.last_error,
            created_at=record.created_at,
            updated_at=record.updated_at,
        )

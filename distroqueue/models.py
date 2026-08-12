from __future__ import annotations

import time
import uuid
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from distroqueue import config


class JobState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    DEAD = "dead"  # exhausted retries; lives in the dead-letter queue


class Job(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    queue: str = config.DEFAULT_QUEUE
    task_name: str
    args: list[Any] = Field(default_factory=list)
    kwargs: dict[str, Any] = Field(default_factory=dict)

    state: JobState = JobState.PENDING
    attempts: int = 0
    max_attempts: int = config.DEFAULT_MAX_ATTEMPTS

    # Phase 2 fields — present now so the schema never has to migrate later
    # (see ENGINEER_NOTES.md). Unused until Phase 2/3 land.
    idempotency_key: str | None = None
    available_at: float = Field(default_factory=time.time)
    worker_id: str | None = None
    lock_token: str | None = None

    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

    last_error: str | None = None
    result: Any | None = None

    def touch(self) -> None:
        self.updated_at = time.time()

"""The job record as Python sees it."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any


class JobState(str, Enum):
    """Where a job is in its life. The values match the ``state`` column."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    CANCELLED = "cancelled"

    @property
    def is_final(self) -> bool:
        """True when no worker will touch the job again without a manual retry."""
        return self in (JobState.SUCCEEDED, JobState.DEAD, JobState.CANCELLED)


@dataclass(frozen=True)
class Job:
    """A snapshot of one row of ``perdure_jobs``.

    A ``Job`` is immutable: it shows the row as it was when it was read.
    """

    id: int
    queue: str
    task: str
    args: dict[str, Any]
    state: JobState
    priority: int
    attempt: int
    max_attempts: int
    run_at: datetime
    idempotency_key: str | None
    locked_by: str | None
    lease_expires_at: datetime | None
    errors: list[dict[str, Any]]
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Job:
        """Build a job from a database row. Columns this version does not know are ignored."""
        return cls(
            id=row["id"],
            queue=row["queue"],
            task=row["task"],
            args=row["args"],
            state=JobState(row["state"]),
            priority=row["priority"],
            attempt=row["attempt"],
            max_attempts=row["max_attempts"],
            run_at=row["run_at"],
            idempotency_key=row["idempotency_key"],
            locked_by=row["locked_by"],
            lease_expires_at=row["lease_expires_at"],
            errors=row["errors"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
        )

    @property
    def last_error(self) -> str | None:
        """The error message of the most recent failed attempt, if any."""
        return self.errors[-1]["error"] if self.errors else None

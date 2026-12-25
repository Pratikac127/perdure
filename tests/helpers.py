"""Small helpers shared by the tests."""

from __future__ import annotations

import time
from collections.abc import Callable

import psycopg


def expire_lease(db: psycopg.Connection, job_id: int) -> None:
    """Make a running job look as if its worker stopped heartbeating a while ago."""
    db.execute(
        "UPDATE perdure_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (job_id,),
    )


def wait_until(condition: Callable[[], object], timeout: float = 15.0, what: str = "") -> None:
    """Poll ``condition`` until it is true. Fail the test if it never is."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.02)
    raise AssertionError(f"timed out after {timeout:g}s waiting for {what or 'a condition'}")

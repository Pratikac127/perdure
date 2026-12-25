"""Everything perdure says to PostgreSQL.

Two rules hold for every method here:

* A change of a job's state is a single SQL statement, so it is atomic. No
  other session can see it half done, and a crash cannot leave it half done.
* Every time comes from the database clock (``now()``), never from the clock
  of the machine running the worker. Workers with wrong clocks therefore
  cannot disagree about whether a lease has run out.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout

from . import migrations
from .errors import PerdureError
from .job import Job, JobState

#: Longest error message and traceback kept per failed attempt, in characters.
MAX_ERROR_CHARS = 8_000

_SMALLINT_MIN, _SMALLINT_MAX = -32_768, 32_767

_INSERT = """
    INSERT INTO perdure_jobs
        (queue, task, args, priority, max_attempts, run_at, idempotency_key)
    VALUES (
        %(queue)s, %(task)s, %(args)s, %(priority)s, %(max_attempts)s,
        COALESCE(
            %(run_at)s::timestamptz,
            now() + make_interval(secs => %(delay)s::double precision)
        ),
        %(idempotency_key)s
    )
    ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
    RETURNING *
"""

# FOR UPDATE SKIP LOCKED is what makes this a queue. Two workers running this
# statement at the same moment never wait for each other and never get the
# same row: each one skips the rows the other has already locked.
_CLAIM = """
    WITH next AS (
        SELECT id
        FROM perdure_jobs
        WHERE state = 'queued'
          AND queue = ANY(%(queues)s)
          AND run_at <= now()
        ORDER BY priority DESC, run_at, id
        LIMIT %(limit)s
        FOR UPDATE SKIP LOCKED
    )
    UPDATE perdure_jobs AS j
    SET state = 'running',
        attempt = j.attempt + 1,
        locked_by = %(worker_id)s,
        lease_expires_at = now() + make_interval(secs => %(lease)s::double precision),
        started_at = now()
    FROM next
    WHERE j.id = next.id
    RETURNING j.*
"""

# A lease is identified by job id *and* attempt. One worker can hold a stalled
# thread for attempt 1 and a fresh thread for attempt 2 of the same job; only
# the second one may keep the lease alive.
_HEARTBEAT = """
    UPDATE perdure_jobs AS j
    SET lease_expires_at = now() + make_interval(secs => %(lease)s::double precision)
    FROM unnest(%(ids)s::bigint[], %(attempts)s::integer[]) AS held (id, attempt)
    WHERE j.id = held.id
      AND j.attempt = held.attempt
      AND j.state = 'running'
      AND j.locked_by = %(worker_id)s
    RETURNING j.id, j.attempt
"""

# The WHERE clause is the fence. A worker that lost its lease (it stalled, the
# job was rescued and claimed again) still believes it owns the job, but its
# attempt number is now out of date, so this statement changes nothing for it.
_COMPLETE = """
    UPDATE perdure_jobs
    SET state = 'succeeded',
        finished_at = now(),
        locked_by = NULL,
        lease_expires_at = NULL
    WHERE id = %(id)s
      AND state = 'running'
      AND locked_by = %(worker_id)s
      AND attempt = %(attempt)s
"""

_FAIL = """
    UPDATE perdure_jobs
    SET state = CASE WHEN %(retryable)s AND attempt < max_attempts
                     THEN 'queued' ELSE 'dead' END,
        run_at = CASE WHEN %(retryable)s AND attempt < max_attempts
                      THEN now() + make_interval(secs => %(retry_in)s::double precision)
                      ELSE run_at END,
        finished_at = CASE WHEN %(retryable)s AND attempt < max_attempts
                           THEN NULL ELSE now() END,
        locked_by = NULL,
        lease_expires_at = NULL,
        errors = errors || jsonb_build_object(
            'attempt', attempt,
            'at', now(),
            'error', %(error)s::text,
            'traceback', %(traceback)s::text
        )
    WHERE id = %(id)s
      AND state = 'running'
      AND locked_by = %(worker_id)s
      AND attempt = %(attempt)s
    RETURNING state
"""

# A running job whose lease has expired belongs to a worker that died or
# stalled. The attempt it was on counts as failed. SKIP LOCKED lets several
# workers run this at once without doing the same work twice.
_RESCUE = """
    WITH expired AS (
        SELECT id
        FROM perdure_jobs
        WHERE state = 'running'
          AND lease_expires_at < now()
        ORDER BY lease_expires_at
        LIMIT %(limit)s
        FOR UPDATE SKIP LOCKED
    )
    UPDATE perdure_jobs AS j
    SET state = CASE WHEN j.attempt < j.max_attempts THEN 'queued' ELSE 'dead' END,
        run_at = CASE WHEN j.attempt < j.max_attempts THEN now() ELSE j.run_at END,
        finished_at = CASE WHEN j.attempt < j.max_attempts THEN NULL ELSE now() END,
        locked_by = NULL,
        lease_expires_at = NULL,
        errors = j.errors || jsonb_build_object(
            'attempt', j.attempt,
            'at', now(),
            'error', 'lease expired: worker ' || j.locked_by || ' stopped sending heartbeats',
            'traceback', NULL
        )
    FROM expired
    WHERE j.id = expired.id
    RETURNING j.id, j.state
"""

_RETRY = """
    UPDATE perdure_jobs
    SET state = 'queued',
        run_at = now(),
        finished_at = NULL,
        max_attempts = GREATEST(max_attempts, attempt + 1)
    WHERE id = %(id)s
      AND state IN ('dead', 'cancelled')
"""

_CANCEL = """
    UPDATE perdure_jobs
    SET state = 'cancelled',
        finished_at = now()
    WHERE id = %(id)s
      AND state = 'queued'
"""


def _rows(
    conn: psycopg.Connection, query: str, params: Mapping[str, Any] | Sequence[Any] | None = None
) -> list[dict[str, Any]]:
    """Run a statement and return its rows as dictionaries."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, params)
        return cur.fetchall() if cur.description else []


def _rowcount(
    conn: psycopg.Connection, query: str, params: Mapping[str, Any] | Sequence[Any] | None = None
) -> int:
    """Run a statement and return how many rows it changed."""
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.rowcount


def _check_args(args: Any) -> None:
    if not isinstance(args, dict) or not all(isinstance(key, str) for key in args):
        raise TypeError("args must be a dict with string keys")
    try:
        json.dumps(args)
    except (TypeError, ValueError) as exc:
        raise TypeError(f"args must be JSON-serialisable: {exc}") from exc


class Store:
    """The job table and the operations on it.

    A store owns a connection pool. Create one per process and share it between
    threads.
    """

    def __init__(
        self,
        dsn: str,
        *,
        min_size: int = 1,
        max_size: int = 10,
        connect_timeout: float = 10.0,
    ) -> None:
        self._pool = ConnectionPool(
            dsn,
            min_size=min_size,
            max_size=max_size,
            # autocommit: each statement is its own transaction (see the module
            # docstring). client_encoding: always get text back as str, even from
            # a database created with the SQL_ASCII encoding.
            kwargs={"autocommit": True, "client_encoding": "utf8"},
            open=False,
            name="perdure",
        )
        try:
            self._pool.open(wait=True, timeout=connect_timeout)
        except PoolTimeout as exc:
            self._pool.close()
            raise PerdureError(
                f"could not connect to PostgreSQL within {connect_timeout:g} seconds"
            ) from exc

    def close(self) -> None:
        """Close the connection pool."""
        self._pool.close()

    @contextmanager
    def _connection(self, conn: psycopg.Connection | None = None) -> Iterator[psycopg.Connection]:
        """Yield the caller's connection if there is one, else a pooled one."""
        if conn is not None:
            yield conn
        else:
            with self._pool.connection() as pooled:
                yield pooled

    # -- schema ---------------------------------------------------------------

    def migrate(self) -> list[str]:
        """Bring the schema up to date. Returns the migrations applied by this call."""
        with self._pool.connection() as conn:
            return migrations.migrate(conn)

    # -- producing ------------------------------------------------------------

    def enqueue(
        self,
        *,
        task: str,
        args: dict[str, Any] | None = None,
        queue: str = "default",
        priority: int = 0,
        max_attempts: int = 5,
        delay: float = 0.0,
        run_at: datetime | None = None,
        idempotency_key: str | None = None,
        conn: psycopg.Connection | None = None,
    ) -> tuple[Job, bool]:
        """Add a job. Returns the job and whether this call created it.

        ``delay`` (seconds) and ``run_at`` (an aware datetime) both postpone the
        job; give at most one of them.

        With an ``idempotency_key``, a second call with the same key creates
        nothing and returns the job from the first call, whatever state that
        job is in by then.

        Pass ``conn`` to enqueue inside a transaction of your own. The job then
        becomes visible to workers only if that transaction commits, so it can
        never exist without the data it belongs to, or the other way round.
        Perdure does not commit or roll back a connection you pass in.
        """
        args = {} if args is None else args
        _check_args(args)
        if not task:
            raise ValueError("task must not be empty")
        if not queue:
            raise ValueError("queue must not be empty")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if not _SMALLINT_MIN <= priority <= _SMALLINT_MAX:
            raise ValueError(f"priority must be between {_SMALLINT_MIN} and {_SMALLINT_MAX}")
        if delay < 0:
            raise ValueError("delay must be zero or more")
        if run_at is not None:
            if delay:
                raise ValueError("give delay or run_at, not both")
            if run_at.tzinfo is None:
                raise ValueError("run_at must be timezone-aware")

        params = {
            "queue": queue,
            "task": task,
            "args": Jsonb(args),
            "priority": priority,
            "max_attempts": max_attempts,
            "run_at": run_at,
            "delay": float(delay),
            "idempotency_key": idempotency_key,
        }
        with self._connection(conn) as c:
            # The insert returns nothing when another job already holds the
            # key. That job is normally visible to the SELECT that follows. The
            # loop covers the rare case where it was deleted in between.
            for _ in range(3):
                inserted = _rows(c, _INSERT, params)
                if inserted:
                    return Job.from_row(inserted[0]), True
                existing = _rows(
                    c,
                    "SELECT * FROM perdure_jobs WHERE idempotency_key = %s",
                    (idempotency_key,),
                )
                if existing:
                    return Job.from_row(existing[0]), False
        raise PerdureError(
            f"could not enqueue with idempotency key {idempotency_key!r}: another job holds "
            "the key but is not visible to this transaction (is it running at REPEATABLE READ?)"
        )

    # -- consuming ------------------------------------------------------------

    def claim(
        self,
        *,
        worker_id: str,
        queues: Sequence[str],
        limit: int,
        lease_seconds: float,
    ) -> list[Job]:
        """Take up to ``limit`` runnable jobs and mark them as running for ``worker_id``.

        Each claimed job gets a lease of ``lease_seconds``. The worker must
        finish the job or call :meth:`heartbeat` before the lease runs out;
        otherwise :meth:`rescue_expired` hands the job to someone else.

        Jobs come back best first: higher priority, then earlier ``run_at``,
        then lower id.
        """
        if limit < 1:
            return []
        with self._pool.connection() as conn:
            rows = _rows(
                conn,
                _CLAIM,
                {
                    "worker_id": worker_id,
                    "queues": list(queues),
                    "limit": limit,
                    "lease": float(lease_seconds),
                },
            )
        jobs = [Job.from_row(row) for row in rows]
        jobs.sort(key=lambda job: (-job.priority, job.run_at, job.id))
        return jobs

    def heartbeat(
        self, *, worker_id: str, leases: Sequence[tuple[int, int]], lease_seconds: float
    ) -> set[tuple[int, int]]:
        """Extend leases held by ``worker_id``. Returns the ones it still holds.

        A lease is a ``(job id, attempt)`` pair. A pair missing from the result
        means that lease was lost: the job was rescued, the attempt is over, or
        the job no longer exists.
        """
        if not leases:
            return set()
        with self._pool.connection() as conn:
            rows = _rows(
                conn,
                _HEARTBEAT,
                {
                    "worker_id": worker_id,
                    "ids": [job_id for job_id, _ in leases],
                    "attempts": [attempt for _, attempt in leases],
                    "lease": float(lease_seconds),
                },
            )
        return {(row["id"], row["attempt"]) for row in rows}

    def complete(self, job_id: int, *, worker_id: str, attempt: int) -> bool:
        """Mark a job as succeeded. Returns False if the caller no longer holds the lease."""
        with self._pool.connection() as conn:
            changed = _rowcount(
                conn, _COMPLETE, {"id": job_id, "worker_id": worker_id, "attempt": attempt}
            )
        return changed == 1

    def fail(
        self,
        job_id: int,
        *,
        worker_id: str,
        attempt: int,
        error: str,
        traceback: str | None = None,
        retryable: bool = True,
        retry_in: float = 0.0,
    ) -> JobState | None:
        """Record a failed attempt.

        The job goes back to ``queued``, due in ``retry_in`` seconds, if it is
        ``retryable`` and has attempts left. Otherwise it becomes ``dead``.
        Returns the new state, or None if the caller no longer holds the lease.
        """
        with self._pool.connection() as conn:
            rows = _rows(
                conn,
                _FAIL,
                {
                    "id": job_id,
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "error": error[:MAX_ERROR_CHARS],
                    "traceback": traceback[-MAX_ERROR_CHARS:] if traceback else None,
                    "retryable": retryable,
                    "retry_in": max(0.0, float(retry_in)),
                },
            )
        return JobState(rows[0]["state"]) if rows else None

    def rescue_expired(self, *, limit: int = 100) -> list[tuple[int, JobState]]:
        """Take back running jobs whose lease has expired.

        Each one is queued again at once, or becomes ``dead`` if it has no
        attempts left. Returns ``(job id, new state)`` for every job rescued.
        """
        with self._pool.connection() as conn:
            rows = _rows(conn, _RESCUE, {"limit": limit})
        return [(row["id"], JobState(row["state"])) for row in rows]

    # -- managing -------------------------------------------------------------

    def retry(self, job_id: int) -> bool:
        """Queue a dead or cancelled job again, with one more attempt if it has none left.

        Returns False if the job does not exist or is in another state.
        """
        with self._pool.connection() as conn:
            return _rowcount(conn, _RETRY, {"id": job_id}) == 1

    def cancel(self, job_id: int) -> bool:
        """Cancel a job that has not started. Returns False if it is not queued."""
        with self._pool.connection() as conn:
            return _rowcount(conn, _CANCEL, {"id": job_id}) == 1

    # -- reading --------------------------------------------------------------

    def get(self, job_id: int) -> Job | None:
        """Read one job, or None if there is no job with that id."""
        with self._pool.connection() as conn:
            rows = _rows(conn, "SELECT * FROM perdure_jobs WHERE id = %s", (job_id,))
        return Job.from_row(rows[0]) if rows else None

    def list_jobs(
        self,
        *,
        state: JobState | str | None = None,
        queue: str | None = None,
        limit: int = 50,
    ) -> list[Job]:
        """Read the newest jobs, optionally only those in one state or queue."""
        state_value = JobState(state).value if state is not None else None
        with self._pool.connection() as conn:
            rows = _rows(
                conn,
                """
                SELECT * FROM perdure_jobs
                WHERE (%(state)s::text IS NULL OR state = %(state)s)
                  AND (%(queue)s::text IS NULL OR queue = %(queue)s)
                ORDER BY id DESC
                LIMIT %(limit)s
                """,
                {"state": state_value, "queue": queue, "limit": limit},
            )
        return [Job.from_row(row) for row in rows]

    def stats(self) -> dict[str, dict[str, int]]:
        """Count jobs per queue and state: ``{"default": {"queued": 3, ...}}``."""
        with self._pool.connection() as conn:
            rows = _rows(
                conn,
                "SELECT queue, state, count(*) AS n FROM perdure_jobs GROUP BY queue, state",
            )
        counts: dict[str, dict[str, int]] = {}
        for row in rows:
            counts.setdefault(row["queue"], {})[row["state"]] = row["n"]
        return counts

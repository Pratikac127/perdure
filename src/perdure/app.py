"""The application object: where tasks are registered and jobs are enqueued."""

from __future__ import annotations

import os
import threading
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, overload

import psycopg

from .errors import PerdureError
from .job import Job
from .retry import RetryPolicy
from .store import Store

#: Environment variable read when no database URL is passed in.
DATABASE_URL_ENV = "PERDURE_DATABASE_URL"


@dataclass(frozen=True)
class Task:
    """A function registered to run as a job, with its defaults.

    A task is still callable like the function it wraps, which keeps it easy to
    unit-test without a database.
    """

    name: str
    fn: Callable[..., Any]
    queue: str = "default"
    max_attempts: int = 5
    priority: int = 0
    retry: RetryPolicy = field(default_factory=RetryPolicy)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)


@dataclass
class JobContext:
    """What a running task can find out about the job it is running for."""

    job: Job
    worker_id: str
    _lease_lost: threading.Event = field(default_factory=threading.Event, repr=False)

    @property
    def id(self) -> int:
        return self.job.id

    @property
    def attempt(self) -> int:
        """1 on the first try, 2 on the first retry, and so on."""
        return self.job.attempt

    @property
    def max_attempts(self) -> int:
        return self.job.max_attempts

    @property
    def lease_lost(self) -> bool:
        """True once this worker no longer owns the job.

        That happens when heartbeats stopped reaching the database for longer
        than the lease. Another worker may already be running the job again, so
        a long task should check this now and then and stop if it is set.
        """
        return self._lease_lost.is_set()


_CURRENT_JOB: ContextVar[JobContext | None] = ContextVar("perdure_current_job", default=None)


def current_job() -> JobContext:
    """Return the context of the job the calling task is running for.

    Raises :class:`PerdureError` when called from outside a task.
    """
    context = _CURRENT_JOB.get()
    if context is None:
        raise PerdureError("current_job() was called outside a running task")
    return context


class Perdure:
    """Holds the task registry and the database connection for one application.

    Create one instance per process, usually at module level::

        app = Perdure("postgresql://localhost/mydb")

        @app.task(max_attempts=3)
        def send_email(to: str, subject: str) -> None:
            ...

        app.enqueue(send_email, {"to": "ada@example.com", "subject": "Hello"})

    The database is not contacted until it is first needed, so importing a
    module that creates an app is always safe.
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        pool_min_size: int = 1,
        pool_max_size: int = 10,
    ) -> None:
        self._dsn = dsn
        self._pool_min_size = pool_min_size
        self._pool_max_size = pool_max_size
        self._store: Store | None = None
        self._store_lock = threading.Lock()
        self.tasks: dict[str, Task] = {}

    # -- database -------------------------------------------------------------

    @property
    def store(self) -> Store:
        """The job store, connected on first use."""
        with self._store_lock:
            if self._store is None:
                dsn = self._dsn or os.environ.get(DATABASE_URL_ENV)
                if not dsn:
                    raise PerdureError(
                        f"no database URL: pass one to Perdure(...) or set {DATABASE_URL_ENV}"
                    )
                self._store = Store(dsn, min_size=self._pool_min_size, max_size=self._pool_max_size)
            return self._store

    def migrate(self) -> list[str]:
        """Create or update perdure's tables. Returns the migrations applied."""
        return self.store.migrate()

    def close(self) -> None:
        """Close the database connections."""
        with self._store_lock:
            if self._store is not None:
                self._store.close()
                self._store = None

    def __enter__(self) -> Perdure:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    # -- tasks ----------------------------------------------------------------

    @overload
    def task(self, fn: Callable[..., Any]) -> Task: ...

    @overload
    def task(
        self,
        *,
        name: str | None = None,
        queue: str = "default",
        max_attempts: int = 5,
        priority: int = 0,
        retry: RetryPolicy | None = None,
    ) -> Callable[[Callable[..., Any]], Task]: ...

    def task(
        self,
        fn: Callable[..., Any] | None = None,
        *,
        name: str | None = None,
        queue: str = "default",
        max_attempts: int = 5,
        priority: int = 0,
        retry: RetryPolicy | None = None,
    ) -> Task | Callable[[Callable[..., Any]], Task]:
        """Register a function as a task. Use as ``@app.task`` or ``@app.task(...)``.

        The task's name defaults to the function's name. The name is what is
        stored with each job, so renaming a task strands the jobs already
        queued under the old name.

        A job's arguments are passed to the function as keyword arguments.
        """
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")

        def register(function: Callable[..., Any]) -> Task:
            task_name = name or function.__name__
            if task_name in self.tasks:
                raise PerdureError(f"a task named {task_name!r} is already registered")
            task = Task(
                name=task_name,
                fn=function,
                queue=queue,
                max_attempts=max_attempts,
                priority=priority,
                retry=retry or RetryPolicy(),
            )
            self.tasks[task_name] = task
            return task

        return register(fn) if fn is not None else register

    # -- enqueueing -----------------------------------------------------------

    def enqueue(
        self,
        task: Task | str,
        args: dict[str, Any] | None = None,
        *,
        queue: str | None = None,
        priority: int | None = None,
        max_attempts: int | None = None,
        delay: float | timedelta = 0.0,
        run_at: datetime | None = None,
        idempotency_key: str | None = None,
        conn: psycopg.Connection | None = None,
    ) -> Job:
        """Queue a job for ``task`` and return it.

        ``task`` is a registered task or just its name; a name lets a process
        enqueue work for a task whose code it does not import. ``queue``,
        ``priority`` and ``max_attempts`` default to the task's own settings.

        See :meth:`Store.enqueue` for ``delay``, ``run_at``, ``idempotency_key``
        and ``conn``. When the idempotency key already belongs to a job, that
        job is returned and nothing is added.
        """
        if isinstance(task, Task):
            registered: Task | None = task
            task_name = task.name
        else:
            registered = self.tasks.get(task)
            task_name = task

        if isinstance(delay, timedelta):
            delay = delay.total_seconds()

        job, _created = self.store.enqueue(
            task=task_name,
            args=args,
            queue=queue or (registered.queue if registered else "default"),
            priority=priority
            if priority is not None
            else (registered.priority if registered else 0),
            max_attempts=(
                max_attempts
                if max_attempts is not None
                else (registered.max_attempts if registered else 5)
            ),
            delay=delay,
            run_at=run_at,
            idempotency_key=idempotency_key,
            conn=conn,
        )
        return job

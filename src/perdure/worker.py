"""The worker: claims jobs, runs them on a thread pool and keeps their leases alive.

Three kinds of thread are involved:

* the **main loop** (the thread that calls :meth:`Worker.run`) claims as many
  jobs as there are free slots and hands each one to the pool;
* the **job threads** of the pool run the task functions and report the result;
* the **housekeeper** extends the leases of the jobs in flight (heartbeats) and
  rescues jobs whose worker has gone away.

Delivery is *at least once*. A job runs again if its worker dies, stalls past
its lease, or cannot reach the database to report the result. Tasks should
therefore be safe to run twice.
"""

from __future__ import annotations

import logging
import os
import queue
import socket
import threading
import time
import traceback as traceback_module
import uuid
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

import psycopg

from .app import _CURRENT_JOB, JobContext, Perdure, Task
from .errors import NonRetryable, UnknownTask
from .job import Job, JobState
from .retry import RetryPolicy

log = logging.getLogger("perdure.worker")

_DEFAULT_RETRY = RetryPolicy()


def default_worker_id() -> str:
    """A name that is unique to this worker: host, process id and a random suffix."""
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


class _Wakeup:
    """Lets other threads, and signal handlers, wake the main loop early.

    A ``threading.Event`` would be the obvious tool, but its ``set()`` takes a
    lock, and ``Worker.stop()`` is called from signal handlers. A handler runs
    on the main thread; if it interrupted that thread while it held the same
    lock, the process would deadlock on Ctrl+C. ``SimpleQueue.put()`` is
    documented as safe to call from a signal handler, so tokens on a queue are
    used instead.
    """

    def __init__(self) -> None:
        self._tokens: queue.SimpleQueue[None] = queue.SimpleQueue()

    def set(self) -> None:
        self._tokens.put(None)

    def clear(self) -> None:
        try:
            while True:
                self._tokens.get_nowait()
        except queue.Empty:
            pass

    def wait(self, timeout: float) -> None:
        try:
            self._tokens.get(timeout=timeout)
        except queue.Empty:
            pass


@dataclass
class _Running:
    """A job this worker is heartbeating."""

    job: Job
    lease_lost: threading.Event = field(default_factory=threading.Event)


class Worker:
    """Runs the jobs of one or more queues.

    ``lease_seconds`` is how long a job may go without a heartbeat before other
    workers treat this one as dead and take the job back. Short leases recover
    from a crash sooner; long leases tolerate longer stalls (a long garbage
    collection pause, a slow network) without running a job twice.
    """

    def __init__(
        self,
        app: Perdure,
        *,
        queues: Sequence[str] = ("default",),
        concurrency: int = 4,
        poll_interval: float = 1.0,
        lease_seconds: float = 30.0,
        heartbeat_interval: float | None = None,
        rescue_interval: float | None = None,
        shutdown_timeout: float = 30.0,
        worker_id: str | None = None,
    ) -> None:
        if not queues:
            raise ValueError("a worker needs at least one queue")
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if heartbeat_interval is None:
            heartbeat_interval = lease_seconds / 3
        if not 0 < heartbeat_interval < lease_seconds:
            raise ValueError("heartbeat_interval must be positive and shorter than the lease")
        if rescue_interval is None:
            rescue_interval = lease_seconds
        if rescue_interval <= 0:
            raise ValueError("rescue_interval must be positive")

        self.queues = tuple(queues)
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.lease_seconds = lease_seconds
        self.heartbeat_interval = heartbeat_interval
        self.rescue_interval = rescue_interval
        self.shutdown_timeout = shutdown_timeout
        self.worker_id = worker_id or default_worker_id()

        self._app = app
        self._stop = threading.Event()
        self._wake = _Wakeup()
        self._lock = threading.Lock()
        # Leases to heartbeat, keyed by (job id, attempt). The attempt is part of
        # the key because this worker can claim a job again while a stalled
        # thread of its own is still busy with an earlier attempt.
        self._running: dict[tuple[int, int], _Running] = {}
        self._active = 0  # jobs handed to the pool whose outcome is not yet recorded
        self._executed = 0
        self._executor: ThreadPoolExecutor | None = None
        self._housekeeper: threading.Thread | None = None
        self._housekeeper_stop = threading.Event()

    # -- public ---------------------------------------------------------------

    @property
    def in_flight(self) -> int:
        """Jobs this worker has claimed and not yet finished."""
        with self._lock:
            return self._active

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    def stop(self) -> None:
        """Ask the worker to stop. Safe to call from any thread or a signal handler.

        The worker claims nothing more, waits up to ``shutdown_timeout`` seconds
        for the jobs in flight, and then :meth:`run` returns.
        """
        self._stop.set()
        self._wake.set()

    def run(self) -> None:
        """Process jobs until :meth:`stop` is called."""
        log.info(
            "worker %s started: queues=%s concurrency=%s lease=%gs",
            self.worker_id,
            ",".join(self.queues),
            self.concurrency,
            self.lease_seconds,
        )
        self._start()
        try:
            self._loop(until_idle=False, deadline=None)
        finally:
            self._finish()
        log.info("worker %s stopped", self.worker_id)

    def drain(self, timeout: float = 30.0) -> int:
        """Process jobs until none is runnable and none is in flight, then return.

        Returns the number of job attempts executed. Jobs scheduled for later
        (delayed jobs, retries still backing off) are left alone. Raises
        ``TimeoutError`` if the queue is not empty after ``timeout`` seconds.
        Meant for tests and scripts; a long-running service uses :meth:`run`.
        """
        with self._lock:
            before = self._executed
        self._start()
        try:
            self._loop(until_idle=True, deadline=time.monotonic() + timeout)
        finally:
            self._finish()
        with self._lock:
            return self._executed - before

    # -- main loop ------------------------------------------------------------

    def _start(self) -> None:
        self._executor = ThreadPoolExecutor(
            max_workers=self.concurrency, thread_name_prefix="perdure-job"
        )
        self._housekeeper_stop.clear()
        self._housekeeper = threading.Thread(
            target=self._housekeeping, name="perdure-housekeeper", daemon=True
        )
        self._housekeeper.start()

    def _loop(self, *, until_idle: bool, deadline: float | None) -> None:
        store = self._app.store
        while not self._stop.is_set():
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("the queue was not drained in time")

            # Cleared before looking for work, so a job that finishes while we
            # are looking still wakes the wait below.
            self._wake.clear()
            busy_before = self.in_flight
            free = self.concurrency - busy_before
            claimed: list[Job] = []
            if free > 0:
                try:
                    claimed = store.claim(
                        worker_id=self.worker_id,
                        queues=self.queues,
                        limit=free,
                        lease_seconds=self.lease_seconds,
                    )
                except psycopg.Error as exc:
                    log.warning("could not claim jobs, will try again: %s", exc)
                for job in claimed:
                    self._submit(job)
            if claimed:
                continue  # there may be more; look again at once

            # Nothing was runnable. If nothing was in flight before we looked
            # either, no job of ours can still fail and come back: we are idle.
            if until_idle and busy_before == 0:
                return
            self._wake.wait(self.poll_interval)

    def _submit(self, job: Job) -> None:
        assert self._executor is not None
        with self._lock:
            self._running[(job.id, job.attempt)] = _Running(job)
            self._active += 1
        self._executor.submit(self._execute, job)

    def _finish(self) -> None:
        """Wait for the jobs in flight, then stop the helper threads."""
        deadline = time.monotonic() + self.shutdown_timeout
        while self.in_flight and time.monotonic() < deadline:
            self._wake.clear()
            self._wake.wait(0.05)
        abandoned = self.in_flight

        self._housekeeper_stop.set()
        if self._housekeeper is not None:
            self._housekeeper.join(timeout=5)
            self._housekeeper = None
        if self._executor is not None:
            self._executor.shutdown(wait=False, cancel_futures=True)
            self._executor = None
        if abandoned:
            log.warning(
                "%s job(s) were still running after %gs; "
                "they will be retried once their leases expire",
                abandoned,
                self.shutdown_timeout,
            )

    # -- running one job ------------------------------------------------------

    def _execute(self, job: Job) -> None:
        """Entry point of a job thread."""
        try:
            self._run_job(job)
        except Exception:
            log.exception("unexpected error while handling job %s", job.id)
        finally:
            with self._lock:
                self._running.pop((job.id, job.attempt), None)
                self._active -= 1
                self._executed += 1
            self._wake.set()

    def _run_job(self, job: Job) -> None:
        with self._lock:
            running = self._running[(job.id, job.attempt)]
        task = self._app.tasks.get(job.task)
        context = JobContext(job=job, worker_id=self.worker_id, _lease_lost=running.lease_lost)

        failure: Exception | None = None
        token = _CURRENT_JOB.set(context)
        try:
            if task is None:
                raise UnknownTask(f"no task named {job.task!r} is registered on this worker")
            task.fn(**job.args)
        except Exception as exc:
            # Exceptions that are not ``Exception`` (SystemExit, KeyboardInterrupt)
            # pass through on purpose: the job stays "running" and is rescued
            # when its lease expires.
            failure = exc
        finally:
            _CURRENT_JOB.reset(token)

        # The task is done, so stop extending the lease before reporting.
        with self._lock:
            self._running.pop((job.id, job.attempt), None)

        try:
            if failure is None:
                self._report_success(job)
            else:
                self._report_failure(job, task, failure)
        except psycopg.Error as exc:
            log.error(
                "could not record the outcome of job %s (%s); "
                "it will run again after its lease expires",
                job.id,
                exc,
            )

    def _report_success(self, job: Job) -> None:
        recorded = self._app.store.complete(job.id, worker_id=self.worker_id, attempt=job.attempt)
        if recorded:
            log.info("job %s (%s) succeeded on attempt %s", job.id, job.task, job.attempt)
        else:
            log.warning(
                "job %s (%s) finished, but this worker had lost its lease; result discarded",
                job.id,
                job.task,
            )

    def _report_failure(self, job: Job, task: Task | None, failure: Exception) -> None:
        retryable = not isinstance(failure, NonRetryable)
        policy = task.retry if task is not None else _DEFAULT_RETRY
        retry_in = policy.delay(job.attempt) if retryable else 0.0
        state = self._app.store.fail(
            job.id,
            worker_id=self.worker_id,
            attempt=job.attempt,
            error=f"{type(failure).__name__}: {failure}",
            traceback="".join(
                traceback_module.format_exception(type(failure), failure, failure.__traceback__)
            ),
            retryable=retryable,
            retry_in=retry_in,
        )
        if state is None:
            log.warning(
                "job %s (%s) failed, but this worker had lost its lease; failure discarded",
                job.id,
                job.task,
            )
        elif state is JobState.QUEUED:
            log.warning(
                "job %s (%s) failed on attempt %s of %s, retrying in %.1fs: %s",
                job.id,
                job.task,
                job.attempt,
                job.max_attempts,
                retry_in,
                failure,
            )
        else:
            log.error(
                "job %s (%s) is dead after attempt %s: %s",
                job.id,
                job.task,
                job.attempt,
                failure,
            )

    # -- housekeeping ---------------------------------------------------------

    def _housekeeping(self) -> None:
        """Heartbeat the jobs in flight and rescue abandoned ones, until told to stop."""
        next_rescue = 0.0
        while True:
            now = time.monotonic()
            if now >= next_rescue:
                try:
                    self._rescue()
                    next_rescue = now + self.rescue_interval
                except psycopg.Error as exc:
                    log.warning("could not rescue expired jobs, will try again: %s", exc)
            try:
                self._heartbeat()
            except psycopg.Error as exc:
                log.warning("could not send heartbeats, will try again: %s", exc)
            if self._housekeeper_stop.wait(self.heartbeat_interval):
                return

    def _heartbeat(self) -> None:
        with self._lock:
            held = list(self._running)
        if not held:
            return
        still_held = self._app.store.heartbeat(
            worker_id=self.worker_id, leases=held, lease_seconds=self.lease_seconds
        )
        lost: list[tuple[int, int]] = []
        with self._lock:
            for lease in held:
                running = self._running.get(lease)
                if running is None or lease in still_held or running.lease_lost.is_set():
                    continue
                running.lease_lost.set()
                lost.append(lease)
        for job_id, attempt in lost:
            log.warning(
                "lost the lease on job %s (attempt %s); it may be running again elsewhere",
                job_id,
                attempt,
            )

    def _rescue(self) -> None:
        for job_id, state in self._app.store.rescue_expired():
            if state is JobState.QUEUED:
                log.warning("rescued job %s from a worker that went away; queued again", job_id)
            else:
                log.error("job %s is dead: its worker went away on the last attempt", job_id)

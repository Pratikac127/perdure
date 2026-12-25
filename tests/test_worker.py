"""The worker end to end: real threads, a real database."""

from __future__ import annotations

import threading
import time

import psycopg
import pytest

from helpers import expire_lease, wait_until
from perdure import (
    IMMEDIATE,
    JobState,
    NonRetryable,
    Perdure,
    PerdureError,
    Store,
    Worker,
    current_job,
)


def _worker(app: Perdure, **options) -> Worker:
    options.setdefault("poll_interval", 0.05)
    return Worker(app, **options)


# -- running tasks --------------------------------------------------------------


def test_a_job_runs_with_its_arguments_and_succeeds(app: Perdure, store: Store) -> None:
    calls = []

    @app.task
    def greet(name: str, excited: bool = False) -> None:
        calls.append((name, excited))

    first = app.enqueue(greet, {"name": "Ada"})
    second = app.enqueue(greet, {"name": "Grace", "excited": True})

    executed = _worker(app).drain()

    assert executed == 2
    assert sorted(calls) == [("Ada", False), ("Grace", True)]
    assert store.get(first.id).state is JobState.SUCCEEDED
    assert store.get(second.id).state is JobState.SUCCEEDED


def test_a_task_is_still_an_ordinary_function(app: Perdure) -> None:
    @app.task
    def double(n: int) -> int:
        return n * 2

    assert double(21) == 42
    assert double.name == "double"


def test_two_tasks_cannot_share_a_name(app: Perdure) -> None:
    @app.task(name="job")
    def one() -> None: ...

    with pytest.raises(PerdureError, match="already registered"):

        @app.task(name="job")
        def two() -> None: ...


def test_a_task_can_ask_about_the_job_it_is_running_for(app: Perdure) -> None:
    seen = {}

    @app.task(max_attempts=7)
    def inspect() -> None:
        job = current_job()
        seen.update(id=job.id, attempt=job.attempt, max_attempts=job.max_attempts)
        seen["lease_lost"] = job.lease_lost

    queued = app.enqueue(inspect)
    _worker(app).drain()

    assert seen == {"id": queued.id, "attempt": 1, "max_attempts": 7, "lease_lost": False}


def test_current_job_is_only_available_inside_a_task() -> None:
    with pytest.raises(PerdureError, match="outside a running task"):
        current_job()


# -- failing and retrying -------------------------------------------------------


def test_a_failing_job_is_retried_until_it_works(app: Perdure, store: Store) -> None:
    attempts = []

    @app.task(max_attempts=5, retry=IMMEDIATE)
    def flaky() -> None:
        attempts.append(current_job().attempt)
        if len(attempts) < 3:
            raise ConnectionError("service unavailable")

    queued = app.enqueue(flaky)
    executed = _worker(app).drain()

    assert executed == 3
    assert attempts == [1, 2, 3]
    job = store.get(queued.id)
    assert job.state is JobState.SUCCEEDED
    assert [e["error"] for e in job.errors] == ["ConnectionError: service unavailable"] * 2
    assert "ConnectionError" in job.errors[0]["traceback"]


def test_a_job_that_always_fails_ends_up_dead(app: Perdure, store: Store) -> None:
    @app.task(max_attempts=3, retry=IMMEDIATE)
    def broken() -> None:
        raise ValueError("never works")

    queued = app.enqueue(broken)
    executed = _worker(app).drain()

    assert executed == 3
    job = store.get(queued.id)
    assert job.state is JobState.DEAD
    assert job.attempt == 3
    assert len(job.errors) == 3
    assert job.last_error == "ValueError: never works"


def test_a_failed_job_waits_for_its_backoff(app: Perdure, store: Store) -> None:
    @app.task(max_attempts=3)  # default policy: wait about a second before retrying
    def broken() -> None:
        raise ValueError("boom")

    queued = app.enqueue(broken)
    executed = _worker(app).drain()

    # One attempt ran; the retry is scheduled, so the drain did not wait for it.
    assert executed == 1
    job = store.get(queued.id)
    assert job.state is JobState.QUEUED
    assert job.run_at > job.started_at


def test_non_retryable_sends_a_job_straight_to_dead(app: Perdure, store: Store) -> None:
    @app.task(max_attempts=5, retry=IMMEDIATE)
    def validate(amount: int) -> None:
        raise NonRetryable(f"amount must be positive, got {amount}")

    queued = app.enqueue(validate, {"amount": -5})
    executed = _worker(app).drain()

    assert executed == 1
    job = store.get(queued.id)
    assert job.state is JobState.DEAD
    assert job.last_error == "NonRetryable: amount must be positive, got -5"


def test_a_job_for_a_task_the_worker_does_not_know_fails(app: Perdure, store: Store) -> None:
    queued = app.enqueue("not_registered_here", max_attempts=1)
    _worker(app).drain()

    job = store.get(queued.id)
    assert job.state is JobState.DEAD
    assert "UnknownTask" in job.last_error
    assert "not_registered_here" in job.last_error


def test_a_job_with_arguments_the_task_does_not_accept_fails(app: Perdure, store: Store) -> None:
    @app.task(max_attempts=1)
    def greet(name: str) -> None: ...

    queued = app.enqueue(greet, {"nmae": "typo"})
    _worker(app).drain()

    job = store.get(queued.id)
    assert job.state is JobState.DEAD
    assert "TypeError" in job.last_error


# -- scheduling -----------------------------------------------------------------


def test_a_delayed_job_is_left_for_later(app: Perdure, store: Store) -> None:
    ran = []

    @app.task
    def later() -> None:
        ran.append(True)

    queued = app.enqueue(later, delay=3600)

    assert _worker(app).drain() == 0
    assert ran == []
    assert store.get(queued.id).state is JobState.QUEUED


def test_jobs_run_in_priority_order(app: Perdure) -> None:
    order = []

    @app.task
    def record(label: str) -> None:
        order.append(label)

    app.enqueue(record, {"label": "normal-1"})
    app.enqueue(record, {"label": "urgent"}, priority=10)
    app.enqueue(record, {"label": "normal-2"})
    app.enqueue(record, {"label": "background"}, priority=-10)

    _worker(app, concurrency=1).drain()

    assert order == ["urgent", "normal-1", "normal-2", "background"]


def test_a_worker_ignores_queues_it_was_not_given(app: Perdure, store: Store) -> None:
    ran = []

    @app.task
    def record(label: str) -> None:
        ran.append(label)

    app.enqueue(record, {"label": "mail"}, queue="mail")
    other = app.enqueue(record, {"label": "video"}, queue="video")

    _worker(app, queues=["mail"]).drain()

    assert ran == ["mail"]
    assert store.get(other.id).state is JobState.QUEUED


# -- concurrency ----------------------------------------------------------------


def test_a_worker_runs_as_many_jobs_at_once_as_its_concurrency_allows(app: Perdure) -> None:
    lock = threading.Lock()
    running = 0
    peak = 0

    @app.task
    def busy() -> None:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
        time.sleep(0.25)
        with lock:
            running -= 1

    for _ in range(12):
        app.enqueue(busy)

    _worker(app, concurrency=4).drain()

    assert peak == 4


def test_several_workers_run_every_job_exactly_once(app: Perdure, store: Store) -> None:
    total = 200
    lock = threading.Lock()
    runs: list[int] = []

    @app.task
    def record() -> None:
        with lock:
            runs.append(current_job().id)

    ids = [app.enqueue(record).id for _ in range(total)]

    workers = [_worker(app, concurrency=4) for _ in range(3)]
    threads = [threading.Thread(target=worker.drain) for worker in workers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert sorted(runs) == ids
    assert store.stats() == {"default": {"succeeded": total}}


# -- stopping -------------------------------------------------------------------


def test_stop_lets_the_running_job_finish(app: Perdure, store: Store) -> None:
    started = threading.Event()
    release = threading.Event()

    @app.task
    def slow() -> None:
        started.set()
        release.wait(timeout=20)

    queued = app.enqueue(slow)
    waiting = app.enqueue(slow, delay=3600)
    worker = _worker(app, concurrency=1)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        assert started.wait(timeout=20)
        worker.stop()
        assert worker.stopping
        time.sleep(0.2)
        assert thread.is_alive()  # still waiting for the job in flight
    finally:
        release.set()
    thread.join(timeout=20)

    assert not thread.is_alive()
    assert store.get(queued.id).state is JobState.SUCCEEDED
    assert store.get(waiting.id).state is JobState.QUEUED
    assert worker.in_flight == 0


def test_a_worker_gives_up_waiting_after_the_shutdown_timeout(app: Perdure, store: Store) -> None:
    started = threading.Event()
    release = threading.Event()

    @app.task
    def stuck() -> None:
        started.set()
        release.wait(timeout=20)

    queued = app.enqueue(stuck)
    worker = _worker(app, concurrency=1, shutdown_timeout=0.3)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        assert started.wait(timeout=20)
        worker.stop()
        thread.join(timeout=10)
        # run() returned although the job is still going; it keeps its lease
        # until that expires, and then another worker may take it.
        assert not thread.is_alive()
        assert store.get(queued.id).state is JobState.RUNNING
    finally:
        release.set()
    wait_until(lambda: worker.in_flight == 0, what="the stuck job to return")


# -- leases ---------------------------------------------------------------------


def test_heartbeats_keep_a_long_job_from_being_rescued(app: Perdure, store: Store) -> None:
    @app.task
    def long_running() -> None:
        time.sleep(2.5)  # two and a half times the lease

    queued = app.enqueue(long_running)
    worker = _worker(app, lease_seconds=1.0, heartbeat_interval=0.1, rescue_interval=0.1)

    executed = worker.drain()

    assert executed == 1
    job = store.get(queued.id)
    assert job.state is JobState.SUCCEEDED
    assert job.attempt == 1
    assert job.errors == []


def test_a_task_learns_that_it_lost_its_lease_and_its_result_is_discarded(
    app: Perdure, store: Store, db: psycopg.Connection
) -> None:
    """A whole stall-and-recover story, with the real worker.

    Attempt 1 is running when its lease is taken away (as if the worker had
    stalled). The task notices through ``lease_lost`` and returns. Its result
    must not be recorded, and the job must run again as attempt 2.
    """
    first_attempt_started = threading.Event()
    noticed_loss = threading.Event()
    attempts = []

    @app.task(max_attempts=3, retry=IMMEDIATE)
    def careful() -> None:
        job = current_job()
        attempts.append(job.attempt)
        if job.attempt == 1:
            first_attempt_started.set()
            deadline = time.monotonic() + 20
            while not job.lease_lost and time.monotonic() < deadline:
                time.sleep(0.01)
            if job.lease_lost:
                noticed_loss.set()

    queued = app.enqueue(careful)
    # A long rescue interval: in this test only the test itself rescues.
    worker = _worker(app, lease_seconds=5, heartbeat_interval=0.05, rescue_interval=3600)
    thread = threading.Thread(target=worker.drain)
    thread.start()

    assert first_attempt_started.wait(timeout=20)
    wait_until(lambda: worker.in_flight == 1, what="the job to be in flight")

    # Retry in case a heartbeat lands between the two statements and saves the lease.
    def steal() -> bool:
        expire_lease(db, queued.id)
        return bool(store.rescue_expired())

    wait_until(steal, what="the lease to be taken away")
    thread.join(timeout=30)

    assert noticed_loss.is_set()
    assert attempts == [1, 2]
    job = store.get(queued.id)
    assert job.state is JobState.SUCCEEDED
    assert job.attempt == 2
    assert len(job.errors) == 1 and "lease expired" in job.errors[0]["error"]


def test_a_worker_rescues_jobs_left_behind_by_a_dead_worker(
    app: Perdure, store: Store, db: psycopg.Connection
) -> None:
    ran = []

    @app.task(max_attempts=3)
    def record() -> None:
        ran.append(current_job().attempt)

    queued = app.enqueue(record)
    # A worker claims the job and then vanishes without a trace.
    [orphan] = store.claim(worker_id="ghost", queues=["default"], limit=1, lease_seconds=30)
    expire_lease(db, orphan.id)

    worker = _worker(app, lease_seconds=5, rescue_interval=0.05)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        wait_until(
            lambda: store.get(queued.id).state is JobState.SUCCEEDED,
            what="the orphaned job to be rescued and run",
        )
    finally:
        worker.stop()
        thread.join(timeout=20)

    assert ran == [2]
    job = store.get(queued.id)
    assert "ghost" in job.errors[0]["error"]


# -- configuration --------------------------------------------------------------


@pytest.mark.parametrize(
    "options",
    [
        {"queues": []},
        {"concurrency": 0},
        {"poll_interval": 0},
        {"lease_seconds": 0},
        {"lease_seconds": 10, "heartbeat_interval": 10},
        {"rescue_interval": 0},
    ],
)
def test_impossible_worker_settings_are_rejected(options: dict) -> None:
    with pytest.raises(ValueError):
        Worker(Perdure("postgresql://unused"), **options)


def test_an_app_without_a_database_url_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PERDURE_DATABASE_URL", raising=False)
    with pytest.raises(PerdureError, match="no database URL"):
        Perdure().enqueue("anything")

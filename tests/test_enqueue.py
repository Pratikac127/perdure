"""Adding jobs to the queue."""

from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

from perdure import JobState, Perdure, Store


def _count(db: psycopg.Connection) -> int:
    return db.execute("SELECT count(*) FROM perdure_jobs").fetchone()[0]


def test_a_new_job_is_queued_with_sensible_defaults(app: Perdure) -> None:
    job = app.enqueue("send_email")

    assert job.id == 1
    assert job.task == "send_email"
    assert job.queue == "default"
    assert job.args == {}
    assert job.state is JobState.QUEUED
    assert job.priority == 0
    assert job.attempt == 0
    assert job.max_attempts == 5
    assert job.run_at == job.created_at
    assert job.idempotency_key is None
    assert job.locked_by is None and job.lease_expires_at is None
    assert job.errors == []
    assert job.started_at is None and job.finished_at is None


def test_arguments_come_back_exactly_as_they_went_in(app: Perdure, store: Store) -> None:
    args = {"to": "ada@example.com", "tags": ["a", "b"], "meta": {"n": 1, "ok": True, "x": None}}
    job = app.enqueue("send_email", args)
    assert store.get(job.id).args == args


@pytest.mark.parametrize(
    "bad_args",
    [
        ["not", "a", "dict"],
        {1: "keys must be strings"},
        {"value": object()},
        {"when": datetime(2026, 1, 1)},
    ],
)
def test_arguments_that_cannot_be_stored_as_json_are_rejected(
    app: Perdure, db: psycopg.Connection, bad_args: Any
) -> None:
    with pytest.raises(TypeError):
        app.enqueue("send_email", bad_args)
    assert _count(db) == 0


def test_a_task_passes_its_own_settings_to_its_jobs(app: Perdure) -> None:
    @app.task(queue="mail", max_attempts=2, priority=7)
    def send_email(to: str) -> None: ...

    job = app.enqueue(send_email, {"to": "ada@example.com"})
    assert (job.task, job.queue, job.max_attempts, job.priority) == ("send_email", "mail", 2, 7)

    # The same settings apply when the task is named instead of passed in.
    by_name = app.enqueue("send_email", {"to": "ada@example.com"})
    assert (by_name.queue, by_name.max_attempts, by_name.priority) == ("mail", 2, 7)


def test_settings_given_at_enqueue_time_win_over_the_task_settings(app: Perdure) -> None:
    @app.task(queue="mail", max_attempts=2, priority=7)
    def send_email(to: str) -> None: ...

    job = app.enqueue(send_email, {"to": "x"}, queue="bulk", max_attempts=9, priority=-3)
    assert (job.queue, job.max_attempts, job.priority) == ("bulk", 9, -3)


def test_a_delay_postpones_the_job(app: Perdure) -> None:
    job = app.enqueue("send_email", delay=90)
    assert job.run_at - job.created_at == timedelta(seconds=90)

    as_timedelta = app.enqueue("send_email", delay=timedelta(minutes=5))
    assert as_timedelta.run_at - as_timedelta.created_at == timedelta(minutes=5)


def test_run_at_sets_an_exact_time(app: Perdure) -> None:
    when = datetime(2030, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    assert app.enqueue("send_email", run_at=when).run_at == when


def test_run_at_must_carry_a_time_zone(app: Perdure) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        app.enqueue("send_email", run_at=datetime(2030, 1, 1))


def test_delay_and_run_at_cannot_be_combined(app: Perdure) -> None:
    when = datetime(2030, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="not both"):
        app.enqueue("send_email", delay=5, run_at=when)


@pytest.mark.parametrize(
    "options",
    [
        {"max_attempts": 0},
        {"priority": 40_000},
        {"delay": -1},
        {"queue": ""},
    ],
)
def test_impossible_options_are_rejected(store: Store, options: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        store.enqueue(task="send_email", **options)


def test_the_same_idempotency_key_gives_the_same_job(store: Store, db: psycopg.Connection) -> None:
    first, created_first = store.enqueue(task="charge", idempotency_key="order-42")
    second, created_second = store.enqueue(
        task="charge", args={"ignored": True}, idempotency_key="order-42"
    )

    assert created_first is True
    assert created_second is False
    assert second.id == first.id
    assert second.args == {}  # the first call wins; the second adds nothing
    assert _count(db) == 1


def test_an_idempotency_key_still_holds_after_the_job_has_finished(store: Store) -> None:
    first, _ = store.enqueue(task="charge", idempotency_key="order-42")
    [claimed] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    assert store.complete(claimed.id, worker_id="w", attempt=claimed.attempt)

    again, created = store.enqueue(task="charge", idempotency_key="order-42")
    assert created is False
    assert again.id == first.id
    assert again.state is JobState.SUCCEEDED


def test_different_keys_and_missing_keys_never_collide(
    store: Store, db: psycopg.Connection
) -> None:
    store.enqueue(task="charge", idempotency_key="order-1")
    store.enqueue(task="charge", idempotency_key="order-2")
    store.enqueue(task="charge")
    store.enqueue(task="charge")
    assert _count(db) == 4


def test_many_callers_racing_on_one_key_create_one_job(
    store: Store, db: psycopg.Connection
) -> None:
    racers = 16
    barrier = threading.Barrier(racers)
    results: list[tuple[int, bool]] = []
    lock = threading.Lock()

    def race() -> None:
        barrier.wait(timeout=10)
        job, created = store.enqueue(task="charge", idempotency_key="order-42")
        with lock:
            results.append((job.id, created))

    threads = [threading.Thread(target=race) for _ in range(racers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert len(results) == racers
    assert len({job_id for job_id, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    assert _count(db) == 1


def test_a_job_enqueued_in_a_transaction_that_rolls_back_never_exists(
    app: Perdure, database_url: str, db: psycopg.Connection
) -> None:
    with psycopg.connect(database_url) as conn:
        app.enqueue("send_email", conn=conn)
        conn.rollback()
    assert _count(db) == 0


def test_a_job_enqueued_in_a_transaction_appears_when_it_commits(
    app: Perdure, store: Store, database_url: str, db: psycopg.Connection
) -> None:
    with psycopg.connect(database_url) as conn:
        job = app.enqueue("send_email", conn=conn)
        # Not committed yet: other sessions, and so the workers, cannot see it.
        assert _count(db) == 0
        assert store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30) == []
        conn.commit()
    assert _count(db) == 1
    [claimed] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    assert claimed.id == job.id

"""What can happen to a job after it has been claimed."""

from __future__ import annotations

from datetime import timedelta

import psycopg

from perdure import Job, JobState, Store
from perdure.store import MAX_ERROR_CHARS


def _claim_one(store: Store, worker_id: str = "worker-1", **enqueue_options) -> Job:
    store.enqueue(task="t", **enqueue_options)
    [job] = store.claim(worker_id=worker_id, queues=["default"], limit=1, lease_seconds=30)
    return job


# -- completing -----------------------------------------------------------------


def test_completing_a_job_marks_it_succeeded_and_releases_the_lease(store: Store) -> None:
    job = _claim_one(store)

    assert store.complete(job.id, worker_id="worker-1", attempt=job.attempt) is True

    done = store.get(job.id)
    assert done.state is JobState.SUCCEEDED
    assert done.finished_at is not None
    assert done.locked_by is None and done.lease_expires_at is None
    assert done.state.is_final


def test_only_the_worker_holding_the_lease_can_complete_a_job(store: Store) -> None:
    job = _claim_one(store, "worker-1")

    assert store.complete(job.id, worker_id="worker-2", attempt=job.attempt) is False
    assert store.get(job.id).state is JobState.RUNNING


def test_a_job_cannot_be_completed_for_an_earlier_attempt(store: Store) -> None:
    job = _claim_one(store, "worker-1")

    assert store.complete(job.id, worker_id="worker-1", attempt=job.attempt - 1) is False
    assert store.get(job.id).state is JobState.RUNNING


def test_a_job_cannot_be_completed_twice(store: Store) -> None:
    job = _claim_one(store)
    assert store.complete(job.id, worker_id="worker-1", attempt=job.attempt) is True
    assert store.complete(job.id, worker_id="worker-1", attempt=job.attempt) is False


# -- failing --------------------------------------------------------------------


def test_a_failed_attempt_with_attempts_left_is_queued_for_later(store: Store) -> None:
    job = _claim_one(store, max_attempts=3)

    state = store.fail(
        job.id,
        worker_id="worker-1",
        attempt=job.attempt,
        error="ValueError: boom",
        traceback="Traceback ...",
        retry_in=120,
    )

    assert state is JobState.QUEUED
    after = store.get(job.id)
    assert after.state is JobState.QUEUED
    assert after.attempt == 1
    assert after.locked_by is None and after.lease_expires_at is None
    assert after.finished_at is None
    [entry] = after.errors
    assert entry["attempt"] == 1
    assert entry["error"] == "ValueError: boom"
    assert entry["traceback"] == "Traceback ..."
    assert after.last_error == "ValueError: boom"
    # Due two minutes after the failure was recorded, not before.
    assert timedelta(seconds=119) < after.run_at - after.started_at < timedelta(seconds=125)
    assert store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30) == []


def test_failing_the_last_attempt_kills_the_job(store: Store) -> None:
    job = _claim_one(store, max_attempts=1)

    state = store.fail(job.id, worker_id="worker-1", attempt=job.attempt, error="boom")

    assert state is JobState.DEAD
    dead = store.get(job.id)
    assert dead.state is JobState.DEAD
    assert dead.finished_at is not None
    assert dead.locked_by is None
    assert len(dead.errors) == 1


def test_a_non_retryable_failure_kills_the_job_even_with_attempts_left(store: Store) -> None:
    job = _claim_one(store, max_attempts=5)

    state = store.fail(
        job.id, worker_id="worker-1", attempt=job.attempt, error="bad input", retryable=False
    )

    assert state is JobState.DEAD
    assert store.get(job.id).attempt == 1


def test_a_failure_from_a_worker_without_the_lease_is_ignored(store: Store) -> None:
    job = _claim_one(store, "worker-1")

    assert store.fail(job.id, worker_id="worker-2", attempt=job.attempt, error="boom") is None

    untouched = store.get(job.id)
    assert untouched.state is JobState.RUNNING
    assert untouched.errors == []


def test_every_failed_attempt_is_kept_in_order(store: Store) -> None:
    job = _claim_one(store, max_attempts=3)
    for attempt in (1, 2, 3):
        store.fail(job.id, worker_id="worker-1", attempt=attempt, error=f"failure {attempt}")
        if attempt < 3:
            [job] = store.claim(worker_id="worker-1", queues=["default"], limit=1, lease_seconds=30)

    dead = store.get(job.id)
    assert dead.state is JobState.DEAD
    assert [(e["attempt"], e["error"]) for e in dead.errors] == [
        (1, "failure 1"),
        (2, "failure 2"),
        (3, "failure 3"),
    ]


def test_very_long_errors_are_cut_to_a_fixed_size(store: Store) -> None:
    job = _claim_one(store)
    huge = "x" * (MAX_ERROR_CHARS * 3)

    store.fail(job.id, worker_id="worker-1", attempt=job.attempt, error=huge, traceback=huge)

    [entry] = store.get(job.id).errors
    assert len(entry["error"]) == MAX_ERROR_CHARS
    assert len(entry["traceback"]) == MAX_ERROR_CHARS


# -- heartbeats -----------------------------------------------------------------


def test_a_heartbeat_extends_the_lease(store: Store, db: psycopg.Connection) -> None:
    job = _claim_one(store)
    db.execute(
        "UPDATE perdure_jobs SET lease_expires_at = now() + interval '1 second' WHERE id = %s",
        (job.id,),
    )
    nearly_expired = store.get(job.id).lease_expires_at

    held = store.heartbeat(worker_id="worker-1", leases=[(job.id, job.attempt)], lease_seconds=30)

    assert held == {(job.id, job.attempt)}
    assert store.get(job.id).lease_expires_at - nearly_expired > timedelta(seconds=25)


def test_a_heartbeat_reports_only_the_leases_the_worker_still_holds(store: Store) -> None:
    mine = _claim_one(store, "worker-1")
    theirs = _claim_one(store, "worker-2")
    finished = _claim_one(store, "worker-1")
    store.complete(finished.id, worker_id="worker-1", attempt=finished.attempt)

    held = store.heartbeat(
        worker_id="worker-1",
        leases=[(mine.id, 1), (theirs.id, 1), (finished.id, 1), (999_999, 1)],
        lease_seconds=30,
    )

    assert held == {(mine.id, 1)}
    assert store.heartbeat(worker_id="worker-1", leases=[], lease_seconds=30) == set()


# -- cancelling and retrying by hand --------------------------------------------


def test_a_queued_job_can_be_cancelled(store: Store) -> None:
    job, _ = store.enqueue(task="t")

    assert store.cancel(job.id) is True

    cancelled = store.get(job.id)
    assert cancelled.state is JobState.CANCELLED
    assert cancelled.finished_at is not None
    assert store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30) == []


def test_a_running_job_cannot_be_cancelled(store: Store) -> None:
    job = _claim_one(store)
    assert store.cancel(job.id) is False
    assert store.get(job.id).state is JobState.RUNNING


def test_a_dead_job_can_be_queued_again_with_one_more_attempt(store: Store) -> None:
    job = _claim_one(store, max_attempts=1)
    store.fail(job.id, worker_id="worker-1", attempt=job.attempt, error="boom")

    assert store.retry(job.id) is True

    revived = store.get(job.id)
    assert revived.state is JobState.QUEUED
    assert revived.max_attempts == 2
    assert revived.finished_at is None
    assert len(revived.errors) == 1  # the history is kept
    [again] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    assert again.attempt == 2


def test_a_cancelled_job_can_be_queued_again(store: Store) -> None:
    job, _ = store.enqueue(task="t")
    store.cancel(job.id)

    assert store.retry(job.id) is True
    assert store.get(job.id).state is JobState.QUEUED


def test_only_dead_or_cancelled_jobs_can_be_retried_by_hand(store: Store) -> None:
    running = _claim_one(store)
    queued, _ = store.enqueue(task="t")

    assert store.retry(running.id) is False
    assert store.retry(queued.id) is False
    assert store.retry(999_999) is False
    assert store.get(running.id).state is JobState.RUNNING
    assert store.get(queued.id).state is JobState.QUEUED


# -- reading --------------------------------------------------------------------


def test_reading_a_job_that_does_not_exist_gives_none(store: Store) -> None:
    assert store.get(999_999) is None


def test_stats_count_jobs_per_queue_and_state(store: Store) -> None:
    assert store.stats() == {}

    store.enqueue(task="t")
    store.enqueue(task="t")
    store.enqueue(task="t", queue="mail")
    [job] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    store.complete(job.id, worker_id="w", attempt=job.attempt)

    assert store.stats() == {"default": {"queued": 1, "succeeded": 1}, "mail": {"queued": 1}}


def test_jobs_can_be_listed_newest_first_and_filtered(store: Store) -> None:
    first, _ = store.enqueue(task="t")
    second, _ = store.enqueue(task="t", queue="mail")
    third, _ = store.enqueue(task="t")
    store.cancel(third.id)

    assert [job.id for job in store.list_jobs()] == [third.id, second.id, first.id]
    assert [job.id for job in store.list_jobs(state="queued")] == [second.id, first.id]
    assert [job.id for job in store.list_jobs(state=JobState.CANCELLED)] == [third.id]
    assert [job.id for job in store.list_jobs(queue="mail")] == [second.id]
    assert [job.id for job in store.list_jobs(limit=1)] == [third.id]

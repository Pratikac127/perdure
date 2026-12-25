"""Recovering jobs from workers that died or stalled, using only the store."""

from __future__ import annotations

import psycopg

from helpers import expire_lease
from perdure import Job, JobState, Store


def _claim_one(store: Store, worker_id: str = "worker-1", **enqueue_options) -> Job:
    store.enqueue(task="t", **enqueue_options)
    [job] = store.claim(worker_id=worker_id, queues=["default"], limit=1, lease_seconds=30)
    return job


def test_a_job_with_a_live_lease_is_left_alone(store: Store) -> None:
    job = _claim_one(store)

    assert store.rescue_expired() == []
    assert store.get(job.id).state is JobState.RUNNING


def test_a_job_whose_lease_expired_is_queued_again(store: Store, db: psycopg.Connection) -> None:
    job = _claim_one(store, "worker-1")
    expire_lease(db, job.id)

    assert store.rescue_expired() == [(job.id, JobState.QUEUED)]

    rescued = store.get(job.id)
    assert rescued.state is JobState.QUEUED
    assert rescued.locked_by is None and rescued.lease_expires_at is None
    [entry] = rescued.errors
    assert entry["attempt"] == 1
    assert "lease expired" in entry["error"]
    assert "worker-1" in entry["error"]

    # It is runnable at once, and the next claim is a new attempt.
    [again] = store.claim(worker_id="worker-2", queues=["default"], limit=1, lease_seconds=30)
    assert again.id == job.id
    assert again.attempt == 2
    assert again.locked_by == "worker-2"


def test_a_job_abandoned_on_its_last_attempt_is_dead(store: Store, db: psycopg.Connection) -> None:
    job = _claim_one(store, max_attempts=1)
    expire_lease(db, job.id)

    assert store.rescue_expired() == [(job.id, JobState.DEAD)]

    dead = store.get(job.id)
    assert dead.state is JobState.DEAD
    assert dead.finished_at is not None


def test_a_job_that_keeps_killing_its_worker_stops_after_max_attempts(
    store: Store, db: psycopg.Connection
) -> None:
    """A job that crashes every worker must not go round for ever."""
    store.enqueue(task="t", max_attempts=3)
    states = []
    for _ in range(3):
        [job] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
        expire_lease(db, job.id)
        [(_, state)] = store.rescue_expired()
        states.append(state)

    assert states == [JobState.QUEUED, JobState.QUEUED, JobState.DEAD]
    assert store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30) == []


def test_a_heartbeat_in_time_prevents_the_rescue(store: Store, db: psycopg.Connection) -> None:
    job = _claim_one(store, "worker-1")
    expire_lease(db, job.id)
    store.heartbeat(worker_id="worker-1", leases=[(job.id, job.attempt)], lease_seconds=30)

    assert store.rescue_expired() == []
    assert store.get(job.id).state is JobState.RUNNING


def test_the_rescue_limit_is_respected(store: Store, db: psycopg.Connection) -> None:
    jobs = [_claim_one(store) for _ in range(5)]
    for job in jobs:
        expire_lease(db, job.id)

    assert len(store.rescue_expired(limit=2)) == 2
    assert len(store.rescue_expired(limit=10)) == 3


def test_a_worker_that_lost_its_lease_cannot_finish_the_job(
    store: Store, db: psycopg.Connection
) -> None:
    """The fencing test.

    Worker 1 stalls. Its lease expires, the job is rescued and worker 2 starts
    it again. Then worker 1 wakes up and tries to report. Both of its reports
    must be refused, or it would overwrite the attempt that is really running.
    """
    stale = _claim_one(store, "worker-1")
    expire_lease(db, stale.id)
    store.rescue_expired()
    [fresh] = store.claim(worker_id="worker-2", queues=["default"], limit=1, lease_seconds=30)

    assert store.complete(stale.id, worker_id="worker-1", attempt=stale.attempt) is False
    assert store.fail(stale.id, worker_id="worker-1", attempt=stale.attempt, error="x") is None
    stale_lease = [(stale.id, stale.attempt)]
    assert store.heartbeat(worker_id="worker-1", leases=stale_lease, lease_seconds=30) == set()

    current = store.get(stale.id)
    assert current.state is JobState.RUNNING
    assert current.locked_by == "worker-2"
    assert current.attempt == 2
    assert store.complete(fresh.id, worker_id="worker-2", attempt=fresh.attempt) is True


def test_the_attempt_number_fences_even_when_the_same_worker_claims_again(
    store: Store, db: psycopg.Connection
) -> None:
    """A stalled thread and a fresh thread of one worker share a worker id.

    Only the attempt number tells them apart.
    """
    stale = _claim_one(store, "worker-1")
    expire_lease(db, stale.id)
    store.rescue_expired()
    [fresh] = store.claim(worker_id="worker-1", queues=["default"], limit=1, lease_seconds=30)

    assert store.complete(stale.id, worker_id="worker-1", attempt=stale.attempt) is False

    # A heartbeat for the old attempt must not keep the new attempt's lease alive.
    expire_lease(db, fresh.id)
    stale_lease = [(stale.id, stale.attempt)]
    assert store.heartbeat(worker_id="worker-1", leases=stale_lease, lease_seconds=30) == set()
    assert store.get(fresh.id).lease_expires_at < store.get(fresh.id).started_at

    fresh_lease = [(fresh.id, fresh.attempt)]
    assert store.heartbeat(worker_id="worker-1", leases=fresh_lease, lease_seconds=30) == {
        (fresh.id, fresh.attempt)
    }
    assert store.complete(fresh.id, worker_id="worker-1", attempt=fresh.attempt) is True

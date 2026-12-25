"""Claiming jobs: which ones a worker gets, in what order, and never the same one twice."""

from __future__ import annotations

import threading
from datetime import timedelta

import psycopg

from perdure import JobState, Store


def _claim(store: Store, worker_id: str = "worker-1", limit: int = 10, queues=("default",)):
    return store.claim(worker_id=worker_id, queues=queues, limit=limit, lease_seconds=30)


def test_a_claimed_job_is_running_and_leased_to_the_worker(store: Store) -> None:
    queued, _ = store.enqueue(task="t")

    [job] = _claim(store, "worker-1")

    assert job.id == queued.id
    assert job.state is JobState.RUNNING
    assert job.attempt == 1
    assert job.locked_by == "worker-1"
    assert job.started_at is not None
    assert job.lease_expires_at - job.started_at == timedelta(seconds=30)


def test_a_job_that_is_already_claimed_is_not_handed_out_again(store: Store) -> None:
    store.enqueue(task="t")
    assert len(_claim(store, "worker-1")) == 1
    assert _claim(store, "worker-2") == []


def test_a_job_is_not_claimed_before_its_time(store: Store, db: psycopg.Connection) -> None:
    job, _ = store.enqueue(task="t", delay=3600)
    assert _claim(store) == []

    db.execute("UPDATE perdure_jobs SET run_at = now() WHERE id = %s", (job.id,))
    assert [claimed.id for claimed in _claim(store)] == [job.id]


def test_higher_priority_goes_first_then_first_in_first_out(store: Store) -> None:
    low_1, _ = store.enqueue(task="t", priority=0)
    high, _ = store.enqueue(task="t", priority=5)
    low_2, _ = store.enqueue(task="t", priority=0)
    urgent, _ = store.enqueue(task="t", priority=9)

    order = [job.id for job in _claim(store, limit=10)]
    assert order == [urgent.id, high.id, low_1.id, low_2.id]


def test_jobs_are_taken_best_first_one_at_a_time(store: Store) -> None:
    low, _ = store.enqueue(task="t", priority=0)
    high, _ = store.enqueue(task="t", priority=5)

    assert [job.id for job in _claim(store, limit=1)] == [high.id]
    assert [job.id for job in _claim(store, limit=1)] == [low.id]


def test_a_worker_only_gets_jobs_from_its_own_queues(store: Store) -> None:
    mail, _ = store.enqueue(task="t", queue="mail")
    video, _ = store.enqueue(task="t", queue="video")
    store.enqueue(task="t", queue="other")

    claimed = _claim(store, queues=("mail", "video"))
    assert sorted(job.id for job in claimed) == [mail.id, video.id]


def test_the_limit_is_respected(store: Store) -> None:
    for _ in range(5):
        store.enqueue(task="t")
    assert len(_claim(store, limit=2)) == 2
    assert _claim(store, limit=0) == []
    assert len(_claim(store, limit=10)) == 3


def test_workers_claiming_at_the_same_time_never_get_the_same_job(store: Store) -> None:
    total = 300
    for _ in range(total):
        store.enqueue(task="t")

    workers = 8
    barrier = threading.Barrier(workers)
    claimed_by: dict[str, list[int]] = {}
    lock = threading.Lock()

    def work(worker_id: str) -> None:
        mine: list[int] = []
        barrier.wait(timeout=10)
        while True:
            batch = _claim(store, worker_id, limit=7)
            if not batch:
                break
            mine.extend(job.id for job in batch)
        with lock:
            claimed_by[worker_id] = mine

    threads = [threading.Thread(target=work, args=(f"worker-{n}",)) for n in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    everything = [job_id for mine in claimed_by.values() for job_id in mine]
    assert len(everything) == total
    assert len(set(everything)) == total
    # SKIP LOCKED means nobody waits for anybody: the work really was shared out.
    assert sum(1 for mine in claimed_by.values() if mine) > 1

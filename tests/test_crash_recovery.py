"""Killing a real worker process in the middle of a job.

The other tests imitate a dead worker by editing its lease. This one does the
real thing: it starts a worker as a separate process, waits until that worker
is inside a job, and kills it without warning. Nothing gets a chance to clean
up. The job must still be finished by another worker.
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
from pathlib import Path

from helpers import wait_until
from perdure import JobState, Perdure, Store, Worker, current_job

TESTS_DIR = Path(__file__).parent
LEASE_SECONDS = 1.5


def test_a_job_survives_its_worker_being_killed(
    app: Perdure, store: Store, database_url: str, tmp_path: Path
) -> None:
    marker = tmp_path / "started.txt"
    queued = app.enqueue("stall_on_first_attempt", {"marker": str(marker)}, max_attempts=3)

    doomed = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "perdure",
            "worker",
            "--app",
            "crash_tasks:app",
            "--lease",
            str(LEASE_SECONDS),
            "--poll",
            "0.1",
        ],
        cwd=TESTS_DIR,
        env={**os.environ, "PERDURE_DATABASE_URL": database_url},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_until(marker.exists, timeout=30, what="the worker process to start the job")
        running = store.get(queued.id)
        assert running.state is JobState.RUNNING
        assert running.attempt == 1
        dead_worker_id = running.locked_by
    finally:
        doomed.kill()  # SIGKILL on Unix, TerminateProcess on Windows: no cleanup runs
        doomed.wait(timeout=30)

    # The database cannot know yet: the job still looks like it is running.
    assert store.get(queued.id).state is JobState.RUNNING

    # A second worker, in this process, knows the same task.
    attempts = []

    @app.task(name="stall_on_first_attempt", max_attempts=3)
    def finish_the_job(marker: str) -> None:
        attempts.append(current_job().attempt)

    survivor = Worker(app, lease_seconds=LEASE_SECONDS, rescue_interval=0.1, poll_interval=0.05)
    thread = threading.Thread(target=survivor.run)
    thread.start()
    try:
        wait_until(
            lambda: store.get(queued.id).state is JobState.SUCCEEDED,
            timeout=30,
            what="the surviving worker to rescue and finish the job",
        )
    finally:
        survivor.stop()
        thread.join(timeout=30)

    job = store.get(queued.id)
    assert attempts == [2]
    assert job.attempt == 2
    assert len(job.errors) == 1
    assert "lease expired" in job.errors[0]["error"]
    assert dead_worker_id in job.errors[0]["error"]

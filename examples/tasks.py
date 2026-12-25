"""A small app to try perdure with.

Run everything from inside this ``examples`` directory::

    export PERDURE_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
    perdure migrate
    python enqueue.py
    perdure worker --app tasks:app

Then look at what happened with ``perdure stats`` and ``perdure jobs``.
"""

from __future__ import annotations

import random
import time

from perdure import NonRetryable, Perdure, RetryPolicy, current_job

# The database URL comes from the PERDURE_DATABASE_URL environment variable.
app = Perdure()


@app.task
def send_welcome_email(to: str) -> None:
    """The plain case: it works the first time."""
    time.sleep(0.2)
    print(f"[send_welcome_email] sent to {to}")


@app.task(queue="media", max_attempts=5, retry=RetryPolicy(base=0.5, max_delay=5))
def resize_image(path: str, width: int) -> None:
    """Fails about half the time, to show retries with backoff."""
    job = current_job()
    if random.random() < 0.5:
        raise ConnectionError("image service timed out")
    print(f"[resize_image] {path} -> {width}px (attempt {job.attempt} of {job.max_attempts})")


@app.task(max_attempts=5)
def charge_order(order_id: int, amount: float) -> None:
    """Shows a failure that retrying cannot fix."""
    if amount <= 0:
        # Trying again will not make the amount valid, so give up at once.
        raise NonRetryable(f"order {order_id} has an invalid amount: {amount}")
    print(f"[charge_order] charged {amount:.2f} for order {order_id}")

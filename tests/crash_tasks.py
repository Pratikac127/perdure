"""Tasks for ``test_crash_recovery.py``.

This module is imported by a real worker process that the test then kills. The
app takes its database URL from the environment, as a deployed app would.
"""

from __future__ import annotations

import time
from pathlib import Path

from perdure import Perdure, current_job

app = Perdure()


@app.task(max_attempts=3)
def stall_on_first_attempt(marker: str) -> None:
    """Hang during the first attempt, so the test can kill the worker mid-job."""
    if current_job().attempt == 1:
        Path(marker).write_text("started", encoding="utf-8")
        time.sleep(600)

"""perdure: durable background jobs on PostgreSQL.

The pieces you normally need::

    from perdure import Perdure, Worker, current_job

    app = Perdure("postgresql://localhost/mydb")

    @app.task(max_attempts=3)
    def send_email(to: str) -> None:
        ...

    app.migrate()
    app.enqueue(send_email, {"to": "ada@example.com"})
    Worker(app).run()
"""

from .app import JobContext, Perdure, Task, current_job
from .errors import NonRetryable, PerdureError, UnknownTask
from .job import Job, JobState
from .retry import IMMEDIATE, RetryPolicy
from .store import Store
from .worker import Worker

__version__ = "0.1.0"

__all__ = [
    "IMMEDIATE",
    "Job",
    "JobContext",
    "JobState",
    "NonRetryable",
    "Perdure",
    "PerdureError",
    "RetryPolicy",
    "Store",
    "Task",
    "UnknownTask",
    "Worker",
    "__version__",
    "current_job",
]

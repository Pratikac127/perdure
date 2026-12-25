"""Command-line interface.

::

    perdure migrate                      create or update the tables
    perdure worker --app tasks:app       run a worker
    perdure stats                        count jobs per queue and state
    perdure jobs --state dead            list jobs
    perdure retry 42                     queue a dead or cancelled job again
    perdure cancel 42                    cancel a job that has not started
"""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import signal
import sys
from collections.abc import Sequence
from types import FrameType

from . import __version__
from .app import DATABASE_URL_ENV, Perdure
from .errors import PerdureError
from .job import Job, JobState
from .store import Store
from .worker import Worker

_STATES = [state.value for state in JobState]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="perdure", description="Durable background jobs on PostgreSQL."
    )
    parser.add_argument("--version", action="version", version=f"perdure {__version__}")
    parser.add_argument(
        "--database-url",
        metavar="URL",
        help=f"PostgreSQL connection URL (default: the {DATABASE_URL_ENV} environment variable)",
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")

    commands.add_parser("migrate", help="create or update perdure's tables")

    worker = commands.add_parser("worker", help="run a worker")
    worker.add_argument(
        "--app",
        required=True,
        metavar="MODULE:NAME",
        help="where the Perdure app lives, for example tasks:app",
    )
    worker.add_argument(
        "--queues", default="default", help="comma-separated queue names (default: default)"
    )
    worker.add_argument("--concurrency", type=int, default=4, help="jobs to run at once")
    worker.add_argument(
        "--lease", type=float, default=30.0, metavar="SECONDS", help="lease length (default: 30)"
    )
    worker.add_argument(
        "--poll",
        type=float,
        default=1.0,
        metavar="SECONDS",
        help="how often to look for work when idle (default: 1)",
    )
    worker.add_argument(
        "--shutdown-timeout",
        type=float,
        default=30.0,
        metavar="SECONDS",
        help="how long to wait for running jobs on shutdown (default: 30)",
    )
    worker.add_argument("--log-level", default="INFO", help="logging level (default: INFO)")

    commands.add_parser("stats", help="count jobs per queue and state")

    jobs = commands.add_parser("jobs", help="list the newest jobs")
    jobs.add_argument("--state", choices=_STATES, help="only jobs in this state")
    jobs.add_argument("--queue", help="only jobs in this queue")
    jobs.add_argument("--limit", type=int, default=20, help="how many to show (default: 20)")

    retry = commands.add_parser("retry", help="queue a dead or cancelled job again")
    retry.add_argument("job_id", type=int)

    cancel = commands.add_parser("cancel", help="cancel a job that has not started")
    cancel.add_argument("job_id", type=int)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI. Returns the process exit code."""
    args = build_parser().parse_args(argv)
    if args.database_url:
        # One place to look for the URL, for the app and for the store alike.
        os.environ[DATABASE_URL_ENV] = args.database_url
    try:
        if args.command == "worker":
            return _run_worker(args)
        return _run_store_command(args)
    except PerdureError as exc:
        print(f"perdure: {exc}", file=sys.stderr)
        return 1


# -- worker ---------------------------------------------------------------------


def load_app(spec: str) -> Perdure:
    """Import the app named by ``module:attribute``, with the current directory importable."""
    module_name, _, attribute = spec.partition(":")
    if not module_name or not attribute:
        raise PerdureError(f"--app must look like module:name, got {spec!r}")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise PerdureError(f"could not import {module_name!r}: {exc}") from exc
    app = getattr(module, attribute, None)
    if not isinstance(app, Perdure):
        raise PerdureError(f"{spec!r} is not a Perdure app")
    return app


def _run_worker(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    app = load_app(args.app)
    worker = Worker(
        app,
        queues=[name.strip() for name in args.queues.split(",") if name.strip()],
        concurrency=args.concurrency,
        lease_seconds=args.lease,
        poll_interval=args.poll,
        shutdown_timeout=args.shutdown_timeout,
    )

    def handle_signal(signum: int, frame: FrameType | None) -> None:
        if worker.stopping:
            # Second signal: the user does not want to wait for running jobs.
            os._exit(130)
        # os.write, not print: a signal handler must not re-enter a buffered stream.
        os.write(2, b"perdure: finishing running jobs; press Ctrl+C again to quit now\n")
        worker.stop()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        worker.run()
    finally:
        abandoned = worker.in_flight
        app.close()
    if abandoned:
        # Job threads cannot be interrupted. Leave now; the leases will expire
        # and other workers will pick the jobs up.
        os._exit(1)
    return 0


# -- store commands -------------------------------------------------------------


def _run_store_command(args: argparse.Namespace) -> int:
    dsn = os.environ.get(DATABASE_URL_ENV)
    if not dsn:
        raise PerdureError(f"no database URL: pass --database-url or set {DATABASE_URL_ENV}")
    store = Store(dsn, max_size=2)
    try:
        if args.command == "migrate":
            applied = store.migrate()
            if applied:
                for name in applied:
                    print(f"applied {name}")
            else:
                print("already up to date")
            return 0
        if args.command == "stats":
            _print_stats(store.stats())
            return 0
        if args.command == "jobs":
            _print_jobs(store.list_jobs(state=args.state, queue=args.queue, limit=args.limit))
            return 0
        if args.command == "retry":
            if store.retry(args.job_id):
                print(f"job {args.job_id} queued again")
                return 0
            print(f"perdure: job {args.job_id} is not dead or cancelled", file=sys.stderr)
            return 1
        if args.command == "cancel":
            if store.cancel(args.job_id):
                print(f"job {args.job_id} cancelled")
                return 0
            print(f"perdure: job {args.job_id} is not queued", file=sys.stderr)
            return 1
        raise PerdureError(f"unknown command {args.command!r}")
    finally:
        store.close()


def _print_table(header: Sequence[str], rows: Sequence[Sequence[object]]) -> None:
    cells = [[str(value) for value in row] for row in rows]
    widths = [
        max(len(header[i]), *(len(row[i]) for row in cells)) if cells else len(header[i])
        for i in range(len(header))
    ]
    for line in [list(header), *cells]:
        print("  ".join(value.ljust(widths[i]) for i, value in enumerate(line)).rstrip())


def _print_stats(stats: dict[str, dict[str, int]]) -> None:
    if not stats:
        print("no jobs")
        return
    _print_table(
        ["queue", *_STATES],
        [
            [queue, *(counts.get(state, 0) for state in _STATES)]
            for queue, counts in sorted(stats.items())
        ],
    )


def _print_jobs(jobs: Sequence[Job]) -> None:
    if not jobs:
        print("no jobs")
        return
    _print_table(
        ["id", "queue", "task", "state", "attempt", "run at", "last error"],
        [
            [
                job.id,
                job.queue,
                job.task,
                job.state.value,
                f"{job.attempt}/{job.max_attempts}",
                job.run_at.strftime("%Y-%m-%d %H:%M:%S%z"),
                _shorten(job.last_error or "", 60),
            ]
            for job in jobs
        ],
    )


def _shorten(text: str, width: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= width else text[: width - 3] + "..."

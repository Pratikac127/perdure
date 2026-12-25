"""The command-line interface."""

from __future__ import annotations

import subprocess
import sys

import psycopg
import pytest

from perdure import JobState, Perdure, PerdureError, Store, __version__
from perdure.cli import load_app, main


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, database_url: str, app: Perdure) -> None:
    """Point the CLI at the test schema, with an empty jobs table."""
    monkeypatch.setenv("PERDURE_DATABASE_URL", database_url)


def test_migrate_creates_the_tables_and_is_safe_to_repeat(
    monkeypatch: pytest.MonkeyPatch, empty_schema_url: str, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PERDURE_DATABASE_URL", empty_schema_url)

    assert main(["migrate"]) == 0
    assert "applied 0001_initial" in capsys.readouterr().out

    assert main(["migrate"]) == 0
    assert "already up to date" in capsys.readouterr().out


def test_the_database_url_can_be_given_as_an_option(
    monkeypatch: pytest.MonkeyPatch, empty_schema_url: str, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("PERDURE_DATABASE_URL", raising=False)
    assert main(["--database-url", empty_schema_url, "migrate"]) == 0
    assert "applied" in capsys.readouterr().out


def test_a_missing_database_url_is_explained(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("PERDURE_DATABASE_URL", raising=False)
    assert main(["stats"]) == 1
    assert "no database URL" in capsys.readouterr().err


def test_stats_show_a_row_per_queue(
    cli_env: None, store: Store, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["stats"]) == 0
    assert capsys.readouterr().out.strip() == "no jobs"

    store.enqueue(task="t")
    store.enqueue(task="t")
    store.enqueue(task="t", queue="mail")

    assert main(["stats"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split() == ["queue", "queued", "running", "succeeded", "dead", "cancelled"]
    assert lines[1].split() == ["default", "2", "0", "0", "0", "0"]
    assert lines[2].split() == ["mail", "1", "0", "0", "0", "0"]


def test_jobs_lists_jobs_and_filters_by_state(
    cli_env: None, store: Store, capsys: pytest.CaptureFixture[str]
) -> None:
    store.enqueue(task="send_email")
    store.enqueue(task="resize_image", max_attempts=1)
    [job] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    store.fail(job.id, worker_id="w", attempt=1, error="ValueError: no such user", retryable=False)

    assert main(["jobs"]) == 0
    listing = capsys.readouterr().out
    assert "send_email" in listing and "resize_image" in listing

    assert main(["jobs", "--state", "dead"]) == 0
    dead_only = capsys.readouterr().out
    assert "ValueError: no such user" in dead_only
    assert ("send_email" in dead_only) != ("resize_image" in dead_only)


def test_retry_and_cancel_report_what_they_did(
    cli_env: None, store: Store, capsys: pytest.CaptureFixture[str]
) -> None:
    job, _ = store.enqueue(task="t")

    assert main(["cancel", str(job.id)]) == 0
    assert store.get(job.id).state is JobState.CANCELLED
    assert main(["cancel", str(job.id)]) == 1  # already cancelled

    assert main(["retry", str(job.id)]) == 0
    assert store.get(job.id).state is JobState.QUEUED
    assert main(["retry", str(job.id)]) == 1  # queued, so there is nothing to retry

    captured = capsys.readouterr()
    assert f"job {job.id} cancelled" in captured.out
    assert f"job {job.id} queued again" in captured.out
    assert "is not queued" in captured.err
    assert "is not dead or cancelled" in captured.err


@pytest.mark.parametrize(
    "spec", ["no_colon", ":app", "module:", "no_such_module_xyz:app", "sys:path"]
)
def test_a_bad_app_reference_is_explained(spec: str) -> None:
    with pytest.raises(PerdureError):
        load_app(spec)


def test_the_module_can_be_run_with_python_dash_m() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "perdure", "--version"],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == f"perdure {__version__}"


def test_the_listing_keeps_long_errors_on_one_line(
    cli_env: None, store: Store, db: psycopg.Connection, capsys: pytest.CaptureFixture[str]
) -> None:
    store.enqueue(task="t", max_attempts=1)
    [job] = store.claim(worker_id="w", queues=["default"], limit=1, lease_seconds=30)
    store.fail(job.id, worker_id="w", attempt=1, error="first line\nsecond line " + "x" * 200)

    assert main(["jobs"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2  # the header and one job
    assert "first line second line" in lines[1]
    assert lines[1].endswith("...")

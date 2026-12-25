"""Creating and updating the schema."""

from __future__ import annotations

import threading

import psycopg
import pytest

from perdure import Store
from perdure.migrations import load_migrations


def _tables(url: str) -> set[str]:
    with psycopg.connect(url) as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
        ).fetchall()
    return {row[0] for row in rows}


def test_migration_files_are_numbered_without_gaps() -> None:
    versions = [migration.version for migration in load_migrations()]
    assert versions == list(range(1, len(versions) + 1))


def test_migrate_creates_the_tables_and_records_what_it_applied(empty_schema_url: str) -> None:
    store = Store(empty_schema_url)
    try:
        applied = store.migrate()
    finally:
        store.close()

    assert applied == [f"{m.version:04d}_{m.name}" for m in load_migrations()]
    assert _tables(empty_schema_url) == {"perdure_jobs", "perdure_migrations"}
    with psycopg.connect(empty_schema_url) as conn:
        recorded = conn.execute("SELECT version FROM perdure_migrations ORDER BY 1").fetchall()
    assert [row[0] for row in recorded] == [m.version for m in load_migrations()]


def test_migrating_twice_changes_nothing(empty_schema_url: str) -> None:
    store = Store(empty_schema_url)
    try:
        assert store.migrate() != []
        assert store.migrate() == []
    finally:
        store.close()


def test_processes_that_migrate_at_the_same_time_do_not_collide(empty_schema_url: str) -> None:
    racers = 6
    barrier = threading.Barrier(racers)
    results: list[list[str]] = []
    errors: list[BaseException] = []

    def race() -> None:
        store = Store(empty_schema_url, max_size=1)
        try:
            barrier.wait(timeout=10)
            results.append(store.migrate())
        except BaseException as exc:  # noqa: BLE001 - reported through the assertion below
            errors.append(exc)
        finally:
            store.close()

    threads = [threading.Thread(target=race) for _ in range(racers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert errors == []
    # Exactly one of them did the work; the others found nothing left to do.
    assert sorted(len(applied) for applied in results) == [0] * (racers - 1) + [
        len(load_migrations())
    ]


def test_the_schema_rejects_an_unknown_state(db: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute("INSERT INTO perdure_jobs (task, state) VALUES ('t', 'bogus')")


def test_the_schema_rejects_a_lease_on_a_job_that_is_not_running(db: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute(
            "INSERT INTO perdure_jobs (task, state, locked_by, lease_expires_at) "
            "VALUES ('t', 'queued', 'worker-1', now())"
        )


def test_the_schema_rejects_a_running_job_without_a_lease(db: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute("INSERT INTO perdure_jobs (task, state) VALUES ('t', 'running')")

"""Schema migrations.

Migrations are plain SQL files in ``perdure/sql``, named
``NNNN_description.sql``. They are applied in order, once each, and recorded in
the ``perdure_migrations`` table.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from importlib import resources

import psycopg
from psycopg.rows import tuple_row

from .errors import PerdureError

_FILE_PATTERN = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")

# Key of the advisory lock that stops two processes from migrating at once.
# The number itself has no meaning; it only has to be the same everywhere.
_ADVISORY_LOCK_KEY = 7_240_531_190


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str


def load_migrations() -> list[Migration]:
    """Read the bundled migration files, ordered by version."""
    found: list[Migration] = []
    for entry in resources.files("perdure").joinpath("sql").iterdir():
        match = _FILE_PATTERN.match(entry.name)
        if not match:
            continue
        found.append(
            Migration(
                version=int(match.group(1)),
                name=match.group(2),
                sql=entry.read_text(encoding="utf-8"),
            )
        )
    found.sort(key=lambda m: m.version)
    versions = [m.version for m in found]
    if len(set(versions)) != len(versions):
        raise PerdureError("two migration files share a version number")
    return found


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply every migration that has not been applied yet.

    Returns the names of the migrations applied by this call, in order. All of
    them run in one transaction, so a failure leaves the schema as it was.
    Calling this from several processes at once is safe: the others wait for
    the first to finish and then find nothing left to do.
    """
    applied_now: list[str] = []
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (_ADVISORY_LOCK_KEY,))
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS perdure_migrations (
                version    integer     PRIMARY KEY,
                name       text        NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        with conn.cursor(row_factory=tuple_row) as cur:
            cur.execute("SELECT version FROM perdure_migrations")
            already = {row[0] for row in cur.fetchall()}
        for migration in load_migrations():
            if migration.version in already:
                continue
            conn.execute(migration.sql)
            conn.execute(
                "INSERT INTO perdure_migrations (version, name) VALUES (%s, %s)",
                (migration.version, migration.name),
            )
            applied_now.append(f"{migration.version:04d}_{migration.name}")
    return applied_now

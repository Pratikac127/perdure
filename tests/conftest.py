"""Shared fixtures.

The tests talk to a real PostgreSQL. Point ``PERDURE_TEST_DATABASE_URL`` at any
database in which you may create a schema::

    PERDURE_TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres pytest

Each test session works inside its own throwaway schema and drops it at the
end, so nothing else in that database is touched.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from perdure import Perdure, Store

ENV = "PERDURE_TEST_DATABASE_URL"


def _base_url() -> str:
    base = os.environ.get(ENV)
    if not base:
        if os.environ.get("CI"):
            pytest.fail(f"{ENV} is not set, so no database test would run")
        pytest.skip(f"set {ENV} to run the tests that need PostgreSQL")
    return base


def _make_schema(base: str) -> tuple[str, str]:
    """Create an empty schema. Returns its name and a URL whose search_path points at it."""
    schema = f"perdure_test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f'CREATE SCHEMA "{schema}"')
    return schema, make_conninfo(base, options=f"-c search_path={schema}")


def _drop_schema(base: str, schema: str) -> None:
    with psycopg.connect(base, autocommit=True) as conn:
        conn.execute(f'DROP SCHEMA "{schema}" CASCADE')


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """URL of a schema with perdure's tables in it, shared by the whole session."""
    base = _base_url()
    schema, url = _make_schema(base)
    try:
        with Perdure(url) as app:
            app.migrate()
        yield url
    finally:
        _drop_schema(base, schema)


@pytest.fixture
def empty_schema_url() -> Iterator[str]:
    """URL of a schema with nothing in it, for the migration tests."""
    base = _base_url()
    schema, url = _make_schema(base)
    try:
        yield url
    finally:
        _drop_schema(base, schema)


@pytest.fixture
def db(database_url: str) -> Iterator[psycopg.Connection]:
    """A plain autocommit connection, for looking at rows and editing them directly."""
    with psycopg.connect(database_url, autocommit=True) as conn:
        yield conn


@pytest.fixture
def app(database_url: str, db: psycopg.Connection) -> Iterator[Perdure]:
    """A fresh app on an empty jobs table."""
    db.execute("TRUNCATE perdure_jobs RESTART IDENTITY")
    with Perdure(database_url, pool_max_size=20) as application:
        yield application


@pytest.fixture
def store(app: Perdure) -> Store:
    return app.store

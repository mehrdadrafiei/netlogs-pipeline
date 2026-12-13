"""Fixtures. DB tests need TEST_DATABASE_URL (a PostgreSQL 14+ database the user may create schemas in)
and skip without it. Every DB test gets its own schema through NETLOGS_SCHEMA and drops it afterwards,
so tests never touch each other or the dev schema."""
from __future__ import annotations

import logging
import os
import uuid

import psycopg
import pytest
from psycopg import sql

from helpers import late_rows, mixed_rows, write_csv
from netlogs.cli import main
from netlogs.db import EXIT_OK, connect, init_db
from netlogs.ingest import file_sha256


@pytest.fixture(autouse=True)
def fresh_log_handler():
    """setup_logging attaches to whatever sys.stderr is at its first call. Clearing the handler
    per test keeps each test's JSON logs in its own captured output."""
    logging.getLogger("netlogs").handlers.clear()


@pytest.fixture
def pg_env(monkeypatch):
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not set")
    schema = "nl_test_" + uuid.uuid4().hex[:10]
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("NETLOGS_SCHEMA", schema)
    monkeypatch.delenv("NETLOGS_FAIL_AT", raising=False)
    with connect() as conn:
        init_db(conn)
    yield schema
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def db(pg_env):
    """Autocommit connection on the test schema, for assertions."""
    with connect() as conn:
        yield conn


@pytest.fixture
def mixed_csv(tmp_path):
    return write_csv(tmp_path / "mixed.csv", mixed_rows())


@pytest.fixture
def late_csv(tmp_path):
    return write_csv(tmp_path / "late.csv", late_rows())


@pytest.fixture
def full_run(db, mixed_csv):
    """Runs the whole pipeline on the mixed fixture and returns its batch_id."""
    assert main(["run", "--file", str(mixed_csv)]) == EXIT_OK
    return file_sha256(mixed_csv)
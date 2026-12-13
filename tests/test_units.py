"""Tests that need no database: SQL file shape, configuration errors, the step ledger helpers
and the failure-injection hook, using small fakes for the connection."""
from __future__ import annotations

import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import pytest

from netlogs.cli import main
from netlogs.db import (EXIT_USAGE, GateStop, InjectedFailure, StepResult, _finish, fail_point,
                        first_stale_step, read_sql, run_step, split_sections, split_statements)


# ---------------------------------------------------------------------------
# SQL files are split on semicolons and sent through psycopg placeholders, so their shape matters
# ---------------------------------------------------------------------------

def test_cleaning_sql_has_six_statements():
    assert len(split_statements(read_sql("cleaning.sql"))) == 6


def test_aggregation_sql_has_four_statements_per_section():
    sections = split_sections(read_sql("aggregation.sql"))
    assert {name: len(stmts) for name, stmts in sections.items()} == {"aggregate": 4, "load": 4}


def test_analytics_sql_has_three_queries():
    assert len(split_statements(read_sql("analytics.sql"))) == 3


@pytest.mark.parametrize("name", ["cleaning.sql", "aggregation.sql"])
def test_only_batch_id_placeholders_use_percent(name):
    assert "%" not in read_sql(name).replace("%(batch_id)s", "")


# ---------------------------------------------------------------------------
# Exit codes for configuration problems (no connection is ever opened)
# ---------------------------------------------------------------------------

def test_missing_database_url_exits_with_usage_code(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert main(["init-db"]) == EXIT_USAGE


def test_bad_schema_name_exits_with_usage_code(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://nobody@127.0.0.1:1/none")
    monkeypatch.setenv("NETLOGS_SCHEMA", "bad;name")
    assert main(["init-db"]) == EXIT_USAGE


def test_bad_arguments_exit_with_two():
    with pytest.raises(SystemExit) as info:
        main(["ingest"])  # --file is required
    assert info.value.code == 2


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------

class FakeResult:
    def __init__(self, one=None, many=None):
        self._one, self._many = one, many or []

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._many


class LogConn:
    """Answers the step-ledger insert and the previous-step status lookup, nothing else."""

    def __init__(self, fail_log=False):
        self.fail_log = fail_log
        self.inserts = []

    def execute(self, sql, params=None):
        if "INSERT INTO etl_step_runs" in sql:
            if self.fail_log:
                raise RuntimeError("ledger insert failed")
            self.inserts.append((sql, params))
            return FakeResult()
        if "FROM etl_step_runs" in sql:
            return FakeResult(one={"status": "SUCCEEDED"})
        raise AssertionError(sql)

    @contextmanager
    def transaction(self):
        yield


class LedgerConn:
    """Evaluates the two queries behind first_stale_step over a list of (step, status, skipped)
    tuples, where the position in the list plays the role of run_id."""

    def __init__(self, runs):
        self.rows = [{"run_id": i + 1, "step": s, "status": st, "skipped": sk}
                     for i, (s, st, sk) in enumerate(runs)]

    def execute(self, sql, params=None):
        if "DISTINCT ON" in sql:
            latest = {}
            for r in self.rows:
                latest[r["step"]] = r
            return FakeResult(many=[{"step": r["step"], "status": r["status"]} for r in latest.values()])
        done = {}
        for r in self.rows:
            if r["status"] == "SUCCEEDED" and not r["skipped"]:
                done[r["step"]] = r["run_id"]
        return FakeResult(many=[{"step": k, "run_id": v} for k, v in done.items()])


# ---------------------------------------------------------------------------
# Fix: finished_at uses the Python clock, like started_at
# ---------------------------------------------------------------------------

def test_step_log_row_gets_finished_at_from_the_python_clock():
    conn = LogConn()
    started = datetime.now(timezone.utc) - timedelta(seconds=5)
    _finish(conn, "clean", "b1", started, time.monotonic(), "SUCCEEDED", StepResult(rows_in=1))
    sql, params = conn.inserts[0]
    assert "finished_at" in sql
    stamps = [p for p in params if isinstance(p, datetime) and p is not started]
    assert len(stamps) == 1
    assert stamps[0].tzinfo is not None
    assert started <= stamps[0] <= datetime.now(timezone.utc) + timedelta(seconds=1)


# ---------------------------------------------------------------------------
# Fix: a failing ledger write cannot hide the gate stop
# ---------------------------------------------------------------------------

def _gate_work(_conn):
    return StepResult(rows_in=1, stop_reason="too many bad timestamps")


def test_gate_stop_is_logged_as_failed_with_the_gate_marker():
    conn = LogConn()
    with pytest.raises(GateStop):
        run_step(conn, "validate", "b1", _gate_work)
    _, params = conn.inserts[0]
    assert "FAILED" in params
    assert any(isinstance(p, str) and p.startswith("GATE_STOP") for p in params)


def test_gate_stop_survives_a_failing_ledger_write():
    with pytest.raises(GateStop):
        run_step(LogConn(fail_log=True), "validate", "b1", _gate_work)


# ---------------------------------------------------------------------------
# Failure-injection hook
# ---------------------------------------------------------------------------

def test_fail_point_is_silent_unless_the_variable_matches(monkeypatch):
    monkeypatch.delenv("NETLOGS_FAIL_AT", raising=False)
    fail_point("clean", "after_sql")
    monkeypatch.setenv("NETLOGS_FAIL_AT", "clean:after_sql")
    fail_point("aggregate", "after_sql")
    fail_point("clean", "elsewhere")
    with pytest.raises(InjectedFailure, match="clean:after_sql"):
        fail_point("clean", "after_sql")


# ---------------------------------------------------------------------------
# Staleness: which step does `run` resume at
# ---------------------------------------------------------------------------

OK, FAILED = "SUCCEEDED", "FAILED"
FIVE = [("ingest", OK, False), ("validate", OK, False), ("clean", OK, False),
        ("aggregate", OK, False), ("load", OK, False)]

SCENARIOS = [
    ("nothing ran yet", [], "ingest"),
    ("everything succeeded in order", FIVE, None),
    ("a no-op re-ingest is not new input", FIVE + [("ingest", OK, True)], None),
    ("several no-op re-ingests", FIVE + [("ingest", OK, True)] * 3, None),
    ("clean re-run on its own", FIVE + [("clean", OK, False)], "aggregate"),
    ("validate re-run on its own", FIVE + [("validate", OK, False)], "clean"),
    ("aggregate re-run on its own", FIVE + [("aggregate", OK, False)], "load"),
    ("load re-run on its own", FIVE + [("load", OK, False)], None),
    ("clean re-run, then aggregate and load follow", FIVE + [("clean", OK, False), ("aggregate", OK, False),
                                                             ("load", OK, False)], None),
    ("aggregate failed", FIVE[:3] + [("aggregate", FAILED, False)], "aggregate"),
    ("load failed after an earlier success", FIVE + [("load", FAILED, False)], "load"),
    ("gate stopped validate", [("ingest", OK, False), ("validate", FAILED, False)], "validate"),
    ("failed clean, then a skipped ingest", FIVE[:2] + [("clean", FAILED, False), ("ingest", OK, True)], "clean"),
]


@pytest.mark.parametrize("label, runs, expected", SCENARIOS, ids=[s[0] for s in SCENARIOS])
def test_first_stale_step(label, runs, expected):
    assert first_stale_step(LedgerConn(runs), "b1") == expected
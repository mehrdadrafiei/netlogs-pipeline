"""Shared plumbing: connection, SQL file helpers, advisory lock, JSON logging and the step runner."""
from __future__ import annotations

import json
import logging
import os
import re
import sys
import time
import zlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

# Exit codes (argparse itself exits with 2 on bad arguments).
EXIT_OK = 0
EXIT_FAILED = 1       # a step or command failed
EXIT_USAGE = 2        # bad arguments or missing configuration
EXIT_GATE_STOP = 3    # the timestamp quality gate stopped the pipeline
EXIT_LOCKED = 4       # another pipeline run holds the lock

STEPS = ["ingest", "validate", "clean", "aggregate", "load"]

SQL_DIR = Path(os.environ.get("NETLOGS_SQL_DIR") or Path(__file__).resolve().parents[2] / "sql")
SLOW_STEP_SECONDS = float(os.environ.get("NETLOGS_SLOW_STEP_SECONDS", "300"))
LOCK_CLASS = 4711  # first key of the advisory lock, the second one is derived from the schema


class ConfigError(Exception):
    """Missing or invalid configuration."""


class StepError(Exception):
    """A step failed for an expected reason (bad input, failed precondition, reconciliation)."""


class GateStop(Exception):
    """The data-quality gate stopped the pipeline."""


class LockHeld(Exception):
    """Another pipeline run holds the advisory lock."""


class InjectedFailure(Exception):
    """Raised on purpose by fail_point, for failure-recovery tests and demos."""


def fail_point(step: str, point: str) -> None:
    """Failure-injection hook. Raises when NETLOGS_FAIL_AT equals '<step>:<point>', for example
    clean:after_sql. The calls sit inside the step transaction, after the step's SQL has run and
    before anything is committed, so an injected failure shows that the whole step rolls back.
    With the variable unset (normal use) this is one dictionary lookup."""
    if os.environ.get("NETLOGS_FAIL_AT") == f"{step}:{point}":
        raise InjectedFailure(f"injected failure at {step}:{point}")


@dataclass
class StepResult:
    rows_in: int | None = None
    rows_out: int | None = None
    rows_rejected: int | None = None
    details: dict = field(default_factory=dict)
    stop_reason: str | None = None  # set by validate: the step commits, is logged as FAILED, then stops the run


# ---------------------------------------------------------------------------
# JSON logging (stderr). Only ids and counts are logged, never row values.
# ---------------------------------------------------------------------------

_logger = logging.getLogger("netlogs")


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "event": record.getMessage(),
        }
        payload.update(getattr(record, "fields", {}))
        return json.dumps(payload, default=str)


def setup_logging() -> None:
    if _logger.handlers:
        return
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_JsonFormatter())
    _logger.addHandler(handler)
    _logger.setLevel(logging.INFO)
    _logger.propagate = False


def log_event(level: str, event: str, **fields) -> None:
    _logger.log(getattr(logging, level), event, extra={"fields": fields})


def short_error(exc: BaseException) -> str:
    """Type and first line of the message. Later lines (for example psycopg's DETAIL) can contain row values."""
    lines = str(exc).splitlines()
    first = lines[0][:300] if lines else ""
    return f"{type(exc).__name__}: {first}" if first else type(exc).__name__


# ---------------------------------------------------------------------------
# Connection, schema and lock
# ---------------------------------------------------------------------------

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def schema_name() -> str | None:
    """Optional NETLOGS_SCHEMA, used to keep tests (or several environments) in separate schemas."""
    name = os.environ.get("NETLOGS_SCHEMA")
    if name and not _IDENTIFIER.match(name):
        raise ConfigError("NETLOGS_SCHEMA must be a plain identifier")
    return name or None


def connect() -> psycopg.Connection:
    """Autocommit connection returning dict rows. Units of work use explicit conn.transaction() blocks."""
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise ConfigError("DATABASE_URL is not set")
    options = "-c timezone=UTC"
    schema = schema_name()
    if schema:
        options += f" -c search_path={schema}"
    return psycopg.connect(url, autocommit=True, row_factory=dict_row, options=options)


def init_db(conn: psycopg.Connection) -> None:
    schema = schema_name()
    if schema:
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    with conn.transaction():
        conn.execute(read_sql("schema.sql"))  # no parameters, so '%' in the file is literal


@contextmanager
def pipeline_lock(conn: psycopg.Connection):
    """Single writer: a session-level advisory lock held for the whole command."""
    key = zlib.crc32((schema_name() or "").encode()) % 2**31
    row = conn.execute("SELECT pg_try_advisory_lock(%s::int, %s::int) AS ok", (LOCK_CLASS, key)).fetchone()
    if not row["ok"]:
        raise LockHeld("another pipeline run holds the lock")
    try:
        yield
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s::int, %s::int)", (LOCK_CLASS, key))


# ---------------------------------------------------------------------------
# SQL files
# ---------------------------------------------------------------------------

def read_sql(name: str) -> str:
    return (SQL_DIR / name).read_text(encoding="utf-8")


def split_statements(text: str) -> list[str]:
    """Split on semicolons (the SQL files use them only as terminators), dropping comment-only chunks."""
    out = []
    for chunk in text.split(";"):
        if any(line.strip() and not line.strip().startswith("--") for line in chunk.splitlines()):
            out.append(chunk.strip())
    return out


def split_sections(text: str) -> dict[str, list[str]]:
    """Split a file on '-- step: <name>' marker lines into {name: [statements]}."""
    parts = re.split(r"^-- step: (\w+)[ \t]*$", text, flags=re.MULTILINE)
    return {parts[i]: split_statements(parts[i + 1]) for i in range(1, len(parts), 2)}


def run_statements(conn: psycopg.Connection, statements: list[str], params: dict) -> dict:
    """Run statements in order and return the row of the last one, which must be a summary SELECT."""
    cur = None
    for stmt in statements:
        cur = conn.execute(stmt, params)
    if cur is None or cur.description is None:
        raise StepError("SQL section does not end with a summary SELECT")
    return cur.fetchone()


# ---------------------------------------------------------------------------
# Metrics and step log
# ---------------------------------------------------------------------------

_UPSERT_METRIC = """
INSERT INTO etl_dq_metrics (batch_id, metric, value, threshold, severity)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (batch_id, metric) DO UPDATE
   SET value = EXCLUDED.value, threshold = EXCLUDED.threshold,
       severity = EXCLUDED.severity, computed_at = now()
"""


def save_metrics(conn: psycopg.Connection, batch_id: str, metrics) -> None:
    """metrics: iterable of (metric, value, threshold, severity). Re-runs overwrite."""
    with conn.cursor() as cur:
        cur.executemany(_UPSERT_METRIC, [(batch_id, *m) for m in metrics])


def latest_status(conn: psycopg.Connection, batch_id: str, step: str) -> str | None:
    row = conn.execute(
        "SELECT status FROM etl_step_runs WHERE batch_id = %s AND step = %s ORDER BY run_id DESC LIMIT 1",
        (batch_id, step),
    ).fetchone()
    return row["status"] if row else None


_LATEST_RUN_PER_STEP = """
SELECT DISTINCT ON (step) step, status
FROM etl_step_runs
WHERE batch_id = %s
ORDER BY step, run_id DESC
"""

# Latest run per step that did the step's work. A repeated ingest of a known file is logged as
# SUCCEEDED with details.skipped and is left out here, otherwise every plain re-run would look
# like new upstream output and mark all later steps stale.
_LATEST_REAL_SUCCESS = """
SELECT step, max(run_id) AS run_id
FROM etl_step_runs
WHERE batch_id = %s AND status = 'SUCCEEDED' AND details ->> 'skipped' IS NULL
GROUP BY step
"""


def first_stale_step(conn: psycopg.Connection, batch_id: str) -> str | None:
    """First step that must run for the batch to be complete and current, or None.

    A step must run when its latest run did not succeed, or when it last succeeded before the step
    upstream of it did (so its input has changed since). run_id order is completion order, which is
    meaningful because there is a single writer.
    """
    latest = {r["step"]: r["status"] for r in conn.execute(_LATEST_RUN_PER_STEP, (batch_id,)).fetchall()}
    done = {r["step"]: r["run_id"] for r in conn.execute(_LATEST_REAL_SUCCESS, (batch_id,)).fetchall()}
    upstream = None
    for step in STEPS:
        mine = done.get(step)
        if latest.get(step) != "SUCCEEDED" or mine is None:
            return step
        if upstream is not None and mine < upstream:
            return step
        upstream = mine
    return None


def _finish(conn, step, batch_id, started, t0, status, result, error=None) -> None:
    # finished_at comes from the same clock as started_at. The column default would use the
    # database clock, and with a remote database any skew would distort durations and alerts.
    finished = datetime.now(timezone.utc)
    duration = round(time.monotonic() - t0, 3)
    conn.execute(
        """INSERT INTO etl_step_runs
               (batch_id, step, status, started_at, finished_at, rows_in, rows_out, rows_rejected, error, details)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (batch_id, step, status, started, finished, result.rows_in, result.rows_out, result.rows_rejected,
         error, Jsonb(result.details)),
    )
    log_event("ERROR" if status == "FAILED" else "INFO", "step_end", step=step, batch_id=batch_id,
              status=status, rows_in=result.rows_in, rows_out=result.rows_out,
              rows_rejected=result.rows_rejected, duration_s=duration, error=error)
    if duration > SLOW_STEP_SECONDS:
        log_event("WARNING", "step_slow", step=step, batch_id=batch_id,
                  duration_s=duration, threshold_s=SLOW_STEP_SECONDS)


def run_step(conn: psycopg.Connection, step: str, batch_id: str,
             work: Callable[[psycopg.Connection], StepResult]) -> StepResult:
    """Run one step: check the previous step succeeded, do the work in one transaction, log the outcome.

    Success or failure, one etl_step_runs row is written after the transaction has ended. A failed
    step leaves no partial data because its transaction rolls back, so re-running it is always safe.
    """
    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    log_event("INFO", "step_start", step=step, batch_id=batch_id)
    try:
        index = STEPS.index(step)
        if index and latest_status(conn, batch_id, STEPS[index - 1]) != "SUCCEEDED":
            raise StepError(f"cannot run {step}: {STEPS[index - 1]} has not succeeded for this batch")
        with conn.transaction():
            result = work(conn)
    except Exception as exc:
        try:
            _finish(conn, step, batch_id, started, t0, "FAILED", StepResult(), short_error(exc))
        except Exception as log_exc:  # keep the original error as the one that is raised
            log_event("ERROR", "step_log_failed", step=step, batch_id=batch_id, error=short_error(log_exc))
        raise
    if result.stop_reason:
        # The step has committed its metrics. If the ledger write fails the run still has to stop
        # with the gate exit code, so the logging error is reported and not allowed to replace it.
        try:
            _finish(conn, step, batch_id, started, t0, "FAILED", result, f"GATE_STOP: {result.stop_reason}")
        except Exception as log_exc:
            log_event("ERROR", "step_log_failed", step=step, batch_id=batch_id, error=short_error(log_exc))
        raise GateStop(result.stop_reason)
    # On success a failed ledger write is left to raise: the work is committed but unrecorded, the
    # next step would refuse to run, and re-running this step is safe because it is idempotent.
    _finish(conn, step, batch_id, started, t0, "SUCCEEDED", result)
    return result

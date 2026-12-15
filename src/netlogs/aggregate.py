"""aggregate and load: recompute the dates a batch touches, then swap them into the mart.

Both steps run the matching section of aggregation.sql. aggregate writes mart_batch_work and records the
affected dates in its step-log details, load reads them back and swaps those dates into the mart.
"""
from __future__ import annotations

import psycopg

from .db import StepError, StepResult, fail_point, read_sql, run_statements, run_step, split_sections


def _section(name: str) -> list[str]:
    return split_sections(read_sql("aggregation.sql"))[name]


def aggregate(conn: psycopg.Connection, batch_id: str) -> StepResult:
    return run_step(conn, "aggregate", batch_id, lambda c: _aggregate(c, batch_id))


def _aggregate(conn: psycopg.Connection, batch_id: str) -> StepResult:
    s = run_statements(conn, _section("aggregate"), {"batch_id": batch_id})
    fail_point("aggregate", "after_sql")
    dates = s["affected_dates"]  # list of ISO date strings
    return StepResult(rows_in=int(s["rows_in"]), rows_out=int(s["rows_out"]),
                      details={"affected_dates": dates, "dates": len(dates)})


def load(conn: psycopg.Connection, batch_id: str) -> StepResult:
    return run_step(conn, "load", batch_id, lambda c: _load(c, batch_id))


def _load(conn: psycopg.Connection, batch_id: str) -> StepResult:
    s = run_statements(conn, _section("load"), {"batch_id": batch_id})
    fail_point("load", "after_sql")  # the swap has run, so a failure here must leave the old mart intact
    if s["rows_in"] != s["rows_out"]:  # raising rolls the swap back
        raise StepError(f"mart row count mismatch: {s['rows_in']} prepared, {s['rows_out']} in mart")
    if s["work_events"] != s["staged_events"]:  # staging moved since aggregate ran, so the swap would be stale
        raise StepError(f"stale hand-off: aggregate counted {s['work_events']} events, staging now has "
                        f"{s['staged_events']} for those dates, re-run aggregate first")
    return StepResult(rows_in=s["rows_in"], rows_out=s["rows_out"],
                      details={"dates_swapped": s["dates_swapped"]})

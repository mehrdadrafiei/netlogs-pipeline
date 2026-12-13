"""clean: raw -> staging + quarantine for one batch, all logic in cleaning.sql."""
from __future__ import annotations

import os

import psycopg

from .db import (StepError, StepResult, fail_point, log_event, read_sql, run_statements, run_step,
                 save_metrics, split_statements)

MIN_CLEAN_RATIO = float(os.environ.get("NETLOGS_MIN_CLEAN_RATIO", "0.5"))  # warn (never stop) below this


def clean(conn: psycopg.Connection, batch_id: str) -> StepResult:
    return run_step(conn, "clean", batch_id, lambda c: _clean(c, batch_id))


def _clean(conn: psycopg.Connection, batch_id: str) -> StepResult:
    s = run_statements(conn, split_statements(read_sql("cleaning.sql")), {"batch_id": batch_id})
    fail_point("clean", "after_sql")  # everything is written and nothing is committed yet

    # Every raw row must end up in exactly one place. Raising here rolls the whole step back.
    if s["rows_in"] != s["rows_staged"] + s["rows_rejected"]:
        raise StepError(f"reconciliation failed: {s['rows_in']} in, "
                        f"{s['rows_staged']} staged, {s['rows_rejected']} rejected")

    ratio = s["rows_staged"] / s["rows_in"] if s["rows_in"] else 0.0
    severity = "WARN" if ratio < MIN_CLEAN_RATIO else "OK"
    if severity == "WARN":
        log_event("WARNING", "clean_ratio_below_threshold", batch_id=batch_id,
                  clean_ratio=round(ratio, 4), threshold=MIN_CLEAN_RATIO)
    log_event("INFO", "bytes_median", batch_id=batch_id, median_bytes=s["median_bytes_staged"],
              median_bytes_raw=s["median_bytes_raw"], rows_imputed=s["bytes_imputed"])

    save_metrics(conn, batch_id, [
        ("clean_ratio", round(ratio, 6), MIN_CLEAN_RATIO, severity),
        ("bytes_median_staged", s["median_bytes_staged"], None, "OK"),
        ("bytes_median_raw", s["median_bytes_raw"], None, "OK"),
        ("bytes_imputed", s["bytes_imputed"], None, "OK"),
        ("status_unknown", s["status_unknown"], None, "OK"),
    ])
    return StepResult(rows_in=s["rows_in"], rows_out=s["rows_staged"], rows_rejected=s["rows_rejected"],
                      details={"rejected_by_reason": s["rejected_by_reason"],
                               "median_bytes_staged": s["median_bytes_staged"],
                               "median_bytes_raw": s["median_bytes_raw"],
                               "bytes_imputed": s["bytes_imputed"],
                               "status_unknown": s["status_unknown"],
                               "clean_ratio": round(ratio, 6)})

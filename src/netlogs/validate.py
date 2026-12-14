"""validate: data-quality checks on raw_network_logs, with the timestamp stop gate.

Counts are independent (a row can appear in several), so they match the assignment's check table.
Row-level rules come from the v_raw_parsed view, the same one the clean step uses.
"""
from __future__ import annotations

import os

import psycopg

from .db import StepError, StepResult, log_event, run_step, save_metrics

TS_GATE = float(os.environ.get("NETLOGS_TS_GATE", "0.05"))  # stop when more than this share of rows has a bad timestamp

# metric -> (limit, severity when the rate is above the limit)
RATE_LIMITS = {
    "bad_timestamp_rate": (TS_GATE, "STOP"),
    "duplicate_rate": (0.10, "WARN"),
    "invalid_ip_rate": (0.05, "WARN"),
    "invalid_port_rate": (0.05, "WARN"),
}

_COUNTS_SQL = """
SELECT count(*)                                                                AS total_records,
       count(*) FILTER (WHERE ts_state = 'empty')                              AS ts_empty,
       count(*) FILTER (WHERE ts_state = 'invalid')                            AS ts_invalid,
       count(*) FILTER (WHERE ts_state = 'out_of_range')                       AS ts_out_of_range,
       count(*) FILTER (WHERE src_state = 'empty' OR dst_state = 'empty')      AS missing_ip,
       count(*) FILTER (WHERE src_state = 'invalid' OR dst_state = 'invalid')  AS invalid_ip,
       count(*) FILTER (WHERE port_state <> 'ok')                              AS invalid_port,
       count(*) FILTER (WHERE bytes_state = 'empty')                           AS missing_bytes,
       count(*) FILTER (WHERE bytes_state IN ('non_numeric', 'out_of_range'))  AS bytes_unparseable,
       count(*) FILTER (WHERE bytes_state = 'negative')                        AS negative_bytes,
       count(*) FILTER (WHERE status_norm IS NULL)                             AS missing_status,
       count(*) FILTER (WHERE rejection_reason IS NOT NULL)                    AS rows_failing_row_checks
FROM v_raw_parsed
WHERE batch_id = %(batch_id)s
"""

# duplicates_raw_key: extra rows sharing the raw composite key, whatever else is wrong with them.
# duplicates_among_valid: extra rows among rows that pass every other check, i.e. what cleaning quarantines.
_DUPLICATES_SQL = """
SELECT
  (SELECT COALESCE(sum(n - 1), 0)::bigint
     FROM (SELECT count(*) AS n FROM raw_network_logs
            WHERE batch_id = %(batch_id)s
            GROUP BY "timestamp", src_ip, dst_ip, port
           HAVING count(*) > 1) g) AS duplicates_raw_key,
  (SELECT COALESCE(sum(n - 1), 0)::bigint
     FROM (SELECT count(*) AS n FROM v_raw_parsed
            WHERE batch_id = %(batch_id)s AND rejection_reason IS NULL
            GROUP BY event_ts, src_ip, dst_ip, port
           HAVING count(*) > 1) g) AS duplicates_among_valid
"""


def validate(conn: psycopg.Connection, batch_id: str) -> StepResult:
    return run_step(conn, "validate", batch_id, lambda c: _validate(c, batch_id))


def _validate(conn: psycopg.Connection, batch_id: str) -> StepResult:
    params = {"batch_id": batch_id}
    counts = conn.execute(_COUNTS_SQL, params).fetchone()
    counts.update(conn.execute(_DUPLICATES_SQL, params).fetchone())

    total = counts["total_records"]
    if total == 0:
        raise StepError("batch has no records")

    # The gate counts empty, unparseable and out-of-range timestamps against all raw rows.
    rates = {
        "bad_timestamp_rate": (counts["ts_empty"] + counts["ts_invalid"] + counts["ts_out_of_range"]) / total,
        "duplicate_rate": counts["duplicates_among_valid"] / total,
        "invalid_ip_rate": (counts["missing_ip"] + counts["invalid_ip"]) / total,
        "invalid_port_rate": counts["invalid_port"] / total,
    }

    log_event("INFO", "dq_counts", batch_id=batch_id, **counts)  # the Part 2 check counts, one log line
    metrics = [(name, value, None, "OK") for name, value in counts.items()]
    stop_reason = None
    for name, value in rates.items():
        limit, level = RATE_LIMITS[name]
        breached = value > limit
        metrics.append((name, round(value, 6), limit, level if breached else "OK"))
        if breached and level == "STOP":
            stop_reason = f"{name} {value:.4f} is above the gate of {limit}"
        elif breached:
            log_event("WARNING", "dq_threshold_breached", batch_id=batch_id, metric=name,
                      value=round(value, 6), threshold=limit)
    save_metrics(conn, batch_id, metrics)  # committed even when the gate stops the run

    # rows_rejected here means "rows failing a row-level check", before deduplication.
    return StepResult(rows_in=total, rows_out=total, rows_rejected=counts["rows_failing_row_checks"],
                      details={"bad_timestamp_rate": round(rates["bad_timestamp_rate"], 6),
                               "duplicates_raw_key": counts["duplicates_raw_key"],
                               "duplicates_among_valid": counts["duplicates_among_valid"]},
                      stop_reason=stop_reason)
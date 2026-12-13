"""Shared test data and small DB helpers.

All fixture data is built in code, so no test depends on the real CSV and every expected number
below can be checked by reading the rows.
"""
from __future__ import annotations

import csv
import math
from pathlib import Path

from netlogs.db import read_sql, split_statements

HEADER = ["timestamp", "src_ip", "dst_ip", "port", "bytes", "protocol", "status", "label", "anomaly_type"]
FILLER = 100  # enough valid rows that the mixed fixture stays below the 5 percent timestamp gate


def row(ts, src, dst, port, nbytes, protocol="TCP", status="SUCCESS", label="benign", anomaly=""):
    return [ts, src, dst, str(port), str(nbytes), protocol, status, label, anomaly]


def write_csv(path: Path, rows, header=None) -> Path:
    """CRLF line endings and no BOM, like the real file."""
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\r\n")
        writer.writerow(header or HEADER)
        writer.writerows(rows)
    return path


def filler_rows(n: int = FILLER):
    """n valid rows on 2024-06-15, one per source IP, bytes 1000 .. 1000+n-1."""
    return [row(f"2024-06-15 01:{i // 60:02d}:{i % 60:02d}", f"10.9.0.{i + 1}", "10.9.1.1", 8080, 1000 + i)
            for i in range(n)]


def mixed_rows():
    """19 hand-built rows, then FILLER valid ones. The comment on each row is its source_record_id."""
    r = row
    rows = [
        r("2024-01-05 10:00:00", "10.0.0.1", "10.0.1.1", 80, 100),                          # 1  valid
        r("2024-01-05 11:00:00", "10.0.0.1", "10.0.1.1", 443, 300, status="TIMEOUT"),       # 2  valid, error event
        r("2024-01-05 12:00:00", "10.0.0.1", "10.0.1.2", 22, "", "SSH", "reset"),           # 3  empty bytes, lower-case status
        r("2024-01-05 09:00:00", "10.0.0.2", "10.0.1.1", 53, 500, "DNS", ""),               # 4  empty status
        r("2024-02-10 00:00:00", "10.0.0.2", "10.0.1.1", 53, 700, "DNS", "ERROR"),          # 5  only row of 2024-02-10
        r("2024-12-31 23:59:59", "10.0.0.3", "10.0.1.1", 80, 900, "HTTP"),                  # 6  last valid second
        r("2024-03-01 08:00:00", "10.0.0.4", "10.0.1.1", 80, 1000, status=""),              # 7  duplicate, empty status
        r("2024-03-01 08:00:00", "10.0.0.4", "10.0.1.1", 80, 1000, status="TIMEOUT"),       # 8  same key, kept
        r("2024-03-02 08:00:00", "10.0.0.5", "10.0.1.1", 80, -5),                           # 9  same key as 10, negative bytes
        r("2024-03-02 08:00:00", "10.0.0.5", "10.0.1.1", 80, 2000),                         # 10 kept, not a duplicate
        r("not-a-timestamp", "10.7.0.1", "10.0.1.1", 80, 10),                               # 11 INVALID_TIMESTAMP
        r("", "10.7.0.2", "10.0.1.1", 80, 10),                                              # 12 INVALID_TIMESTAMP
        r("2024-02-30 12:00:00", "10.7.0.3", "10.0.1.1", 80, 10),                           # 13 INVALID_TIMESTAMP
        r("2025-01-01 00:00:00", "10.7.0.4", "10.0.1.1", 80, 10),                           # 14 TIMESTAMP_OUT_OF_RANGE
        r("2023-12-31 23:59:59", "10.7.0.5", "10.0.1.1", 80, 10),                           # 15 TIMESTAMP_OUT_OF_RANGE
        r("2024-04-01 00:00:00", "", "10.0.1.1", 80, 10),                                   # 16 MISSING_REQUIRED_FIELD
        r("2024-04-01 00:00:01", "10.7.0.7", "192.168.1.256", 80, 10),                      # 17 INVALID_IP
        r("2024-04-01 00:00:02", "10.7.0.8", "10.0.1.1", 0, 10),                            # 18 INVALID_PORT
        r("2024-04-01 00:00:03", "10.7.0.9", "10.0.1.1", "abc", 10),                        # 19 INVALID_PORT
    ]
    return rows + filler_rows()


def late_rows():
    """A tiny second batch with keys disjoint from mixed_rows. It touches 2 dates, one of them old."""
    return [
        row("2024-01-05 13:00:00", "10.0.0.1", "10.0.1.1", 80, 50, status="RESET"),
        row("2024-07-01 08:00:00", "10.0.0.9", "10.0.1.1", 80, 60),
    ]


def gate_rows(bad: int, total: int):
    """total rows of which bad have an empty timestamp, all other fields valid and keys distinct."""
    good = [row(f"2024-06-15 02:{i // 60:02d}:{i % 60:02d}", f"10.8.0.{i + 1}", "10.8.1.1", 443, 100 + i)
            for i in range(total - bad)]
    broken = [row("", f"10.8.2.{i + 1}", "10.8.1.1", 443, 100) for i in range(bad)]
    return good + broken


# Expected results for mixed_rows, derived from the rows above.
MIXED_TOTAL = 19 + FILLER
EXPECTED_REJECTS = {
    "INVALID_TIMESTAMP": 3, "TIMESTAMP_OUT_OF_RANGE": 2, "MISSING_REQUIRED_FIELD": 1, "INVALID_IP": 1,
    "INVALID_PORT": 2, "NEGATIVE_BYTES": 1, "DUPLICATE_RECORD": 1,
}
MIXED_REJECTED = sum(EXPECTED_REJECTS.values())          # 11
MIXED_STAGED = MIXED_TOTAL - MIXED_REJECTED              # 108
MIXED_MART_ROWS = 6 + FILLER                             # one group per (date, ip), the first has 3 events


def disc_median(values):
    """percentile_disc(0.5): the first value whose cumulative share reaches one half."""
    v = sorted(values)
    return v[math.ceil(len(v) / 2) - 1]


# Row 3 is the imputed one, so the median runs over the other staged rows (1, 2, 4, 5, 6, 8, 10 and the filler).
MIXED_USABLE_BYTES = [100, 300, 500, 700, 900, 1000, 2000] + [1000 + i for i in range(FILLER)]
MIXED_MEDIAN = disc_median(MIXED_USABLE_BYTES)


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def scalar(conn, sql, params=None):
    found = conn.execute(sql, params).fetchone()
    return next(iter(found.values())) if found else None


# Content hashes leave out columns that change on every run (loaded_at, rejected_at, computed_at),
# so equal hashes mean equal data.
_HASHES = {
    "batches": "SELECT coalesce(md5(string_agg(ROW(batch_id, source_file, file_bytes, raw_row_count)::text, '|' "
               "ORDER BY batch_id)), 'empty') FROM etl_batches",
    "raw": "SELECT coalesce(md5(string_agg(ROW(batch_id, source_record_id, \"timestamp\", src_ip, dst_ip, port, "
           "bytes, protocol, status, label, anomaly_type)::text, '|' ORDER BY batch_id, source_record_id)), 'empty') "
           "FROM raw_network_logs",
    "rejected": "SELECT coalesce(md5(string_agg(ROW(batch_id, source_record_id, rejection_reason, "
                "kept_source_record_id, original_record)::text, '|' ORDER BY batch_id, source_record_id)), 'empty') "
                "FROM rejected_network_logs",
    "staging": "SELECT coalesce(md5(string_agg(ROW(batch_id, source_record_id, event_ts, src_ip, dst_ip, port, "
               "bytes, bytes_imputed, protocol, status)::text, '|' ORDER BY batch_id, event_ts, src_ip, dst_ip, "
               "port)), 'empty') FROM stg_network_logs",
    "mart": "SELECT coalesce(md5(string_agg(ROW(event_date, src_ip, total_events, total_bytes, avg_bytes, "
            "error_events)::text, '|' ORDER BY event_date, src_ip)), 'empty') FROM mart_daily_network_stats",
}


def snapshot(conn) -> dict:
    """One content hash per layer."""
    return {name: scalar(conn, sql) for name, sql in _HASHES.items()}


def step_counts(conn, status="SUCCEEDED") -> dict:
    rows = conn.execute("SELECT step, count(*) AS n FROM etl_step_runs WHERE status = %s GROUP BY step",
                        (status,)).fetchall()
    return {r["step"]: r["n"] for r in rows}


_ORACLE = """
WITH oracle AS (
    SELECT event_ts::date AS event_date, src_ip,
           count(*)::bigint AS total_events,
           COALESCE(sum(bytes), 0)::bigint AS total_bytes,
           avg(bytes)::double precision AS avg_bytes,
           count(*) FILTER (WHERE status IN ('TIMEOUT', 'RESET'))::bigint AS error_events
    FROM stg_network_logs
    GROUP BY 1, 2
), mart AS (
    SELECT event_date, src_ip, total_events, total_bytes, avg_bytes, error_events
    FROM mart_daily_network_stats
)
SELECT (SELECT count(*) FROM (SELECT * FROM oracle EXCEPT SELECT * FROM mart) a) AS missing_in_mart,
       (SELECT count(*) FROM (SELECT * FROM mart EXCEPT SELECT * FROM oracle) b) AS extra_in_mart
"""


def assert_mart_matches_staging(conn) -> None:
    """The mart must equal a fresh GROUP BY over all of staging."""
    diff = conn.execute(_ORACLE).fetchone()
    assert diff == {"missing_in_mart": 0, "extra_in_mart": 0}, diff


def analytics(conn, number: int):
    """Run query 1, 2 or 3 from sql/analytics.sql as it is shipped and return its rows."""
    return conn.execute(split_statements(read_sql("analytics.sql"))[number - 1]).fetchall()
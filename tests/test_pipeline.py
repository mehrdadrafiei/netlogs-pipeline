"""The pipeline on the hand-built mixed batch (helpers.mixed_rows). The first four tests are the ones the spec
requires. Each test runs in its own schema."""
from __future__ import annotations

from datetime import date, datetime

import pytest

from helpers import (MIXED_MART_ROWS, MIXED_MEDIAN, MIXED_REJECTED, MIXED_STAGED, MIXED_TOTAL,
                     assert_mart_matches_staging, scalar, snapshot)
from netlogs.cli import main
from netlogs.db import EXIT_OK
from netlogs.report import build_report


# ---- required test 1: no duplicates in the mart ------------------------------------------------

def test_mart_has_no_duplicate_keys(db, mixed_csv, full_run):
    assert main(["run", "--file", str(mixed_csv)]) == EXIT_OK        # after a second run too
    assert scalar(db, "SELECT count(*) FROM (SELECT 1 FROM mart_daily_network_stats "
                      "GROUP BY event_date, src_ip HAVING count(*) > 1) d") == 0
    assert scalar(db, "SELECT count(*) FROM (SELECT 1 FROM stg_network_logs "
                      "GROUP BY batch_id, event_ts, src_ip, dst_ip, port HAVING count(*) > 1) d") == 0


# ---- required test 2: no invalid or out-of-range timestamps ------------------------------------

def test_no_invalid_or_out_of_range_timestamps_downstream(db, full_run):
    assert scalar(db, "SELECT count(*) FROM stg_network_logs "
                      "WHERE event_ts < TIMESTAMP '2024-01-01' OR event_ts >= TIMESTAMP '2025-01-01'") == 0
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats "
                      "WHERE event_date < DATE '2024-01-01' OR event_date > DATE '2024-12-31'") == 0
    assert scalar(db, "SELECT max(event_ts) FROM stg_network_logs") == datetime(2024, 12, 31, 23, 59, 59)  # last valid second
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs WHERE rejection_reason IN "
                      "('INVALID_TIMESTAMP', 'TIMESTAMP_OUT_OF_RANGE')") == 5


# ---- required test 3: no negative bytes --------------------------------------------------------

def test_no_negative_bytes_downstream(db, full_run):
    assert scalar(db, "SELECT count(*) FROM stg_network_logs WHERE bytes < 0 OR bytes IS NULL") == 0
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats WHERE total_bytes < 0 OR avg_bytes < 0") == 0
    assert scalar(db, "SELECT count(*) FROM raw_network_logs WHERE bytes LIKE '-%'") == 1   # still in raw
    assert scalar(db, "SELECT rejection_reason FROM rejected_network_logs "
                      "WHERE source_record_id = 9") == "NEGATIVE_BYTES"


# ---- required test 4: re-running changes nothing in any layer ----------------------------------

def test_rerun_is_idempotent_in_every_layer(db, mixed_csv, full_run):
    path = str(mixed_csv)
    baseline = snapshot(db)
    for argv in (["run", "--file", path],                              # everything again
                 ["ingest", "--file", path],                           # known file, no-op
                 ["run", "--file", path, "--from-step", "clean"],
                 ["run", "--file", path, "--from-step", "aggregate"]):
        assert main(argv) == EXIT_OK
        assert snapshot(db) == baseline, argv
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 1


# ---- spec part 2: validation counts ------------------------------------------------------------

def test_validation_counts(db, full_run):
    m = {r["metric"]: r for r in db.execute(
        "SELECT metric, value, severity FROM etl_dq_metrics WHERE batch_id = %s", (full_run,)).fetchall()}
    expected = {"total_records": MIXED_TOTAL, "ts_empty": 1, "ts_invalid": 2, "ts_out_of_range": 2,
                "missing_ip": 1, "invalid_ip": 1, "invalid_port": 2, "missing_bytes": 1, "negative_bytes": 1,
                "missing_status": 2, "duplicates_raw_key": 2, "duplicates_among_valid": 1,
                "bytes_imputed": 1, "status_unknown": 1}
    for name, value in expected.items():
        assert m[name]["value"] == value, name
    assert float(m["bad_timestamp_rate"]["value"]) == pytest.approx(5 / MIXED_TOTAL, abs=1e-6)
    assert m["bad_timestamp_rate"]["severity"] == "OK"               # 4.2 percent, below the gate


# ---- spec part 3: cleaning and quarantine ------------------------------------------------------

def test_cleaning_and_quarantine(db, full_run):
    raw = scalar(db, "SELECT count(*) FROM raw_network_logs")
    staged = scalar(db, "SELECT count(*) FROM stg_network_logs")
    rejected = scalar(db, "SELECT count(*) FROM rejected_network_logs")
    assert (raw, staged, rejected) == (MIXED_TOTAL, MIXED_STAGED, MIXED_REJECTED)
    assert raw == staged + rejected

    reasons = {r["rejection_reason"]: r["n"] for r in db.execute(
        "SELECT rejection_reason, count(*) AS n FROM rejected_network_logs GROUP BY 1").fetchall()}
    assert reasons == {"INVALID_TIMESTAMP": 3, "TIMESTAMP_OUT_OF_RANGE": 2, "MISSING_REQUIRED_FIELD": 1,
                       "INVALID_IP": 1, "INVALID_PORT": 2, "NEGATIVE_BYTES": 1, "DUPLICATE_RECORD": 1}

    rej = {r["source_record_id"]: r for r in db.execute(
        "SELECT source_record_id, rejection_reason, kept_source_record_id FROM rejected_network_logs").fetchall()}
    assert rej[7]["rejection_reason"] == "DUPLICATE_RECORD" and rej[7]["kept_source_record_id"] == 8  # the copy with a status wins
    assert rej[9]["rejection_reason"] == "NEGATIVE_BYTES"            # dedupe runs after validation,
    assert 10 not in rej                                              # so its valid twin survives

    stg = {r["source_record_id"]: r for r in db.execute(
        "SELECT source_record_id, bytes, bytes_imputed, status FROM stg_network_logs").fetchall()}
    assert stg[3]["bytes_imputed"] and stg[3]["bytes"] == MIXED_MEDIAN and stg[3]["status"] == "RESET"
    assert stg[4]["status"] == "UNKNOWN" and not stg[4]["bytes_imputed"]
    assert sum(1 for r in stg.values() if r["bytes_imputed"]) == 1

    # raw is stored as read and quarantine keeps the original values
    assert scalar(db, "SELECT bytes FROM raw_network_logs WHERE source_record_id = 3") == ""
    assert scalar(db, "SELECT original_record ->> 'dst_ip' FROM rejected_network_logs "
                      "WHERE source_record_id = 17") == "192.168.1.256"


# ---- spec part 4: daily aggregation ------------------------------------------------------------

def test_daily_aggregation(db, full_run):
    mart = {(r["event_date"], r["src_ip"]): r for r in db.execute("SELECT * FROM mart_daily_network_stats").fetchall()}
    assert len(mart) == MIXED_MART_ROWS
    assert sum(r["total_events"] for r in mart.values()) == MIXED_STAGED

    g = mart[(date(2024, 1, 5), "10.0.0.1")]                          # rows 1, 2, 3
    assert (g["total_events"], g["error_events"]) == (3, 2)           # TIMEOUT and RESET
    assert g["total_bytes"] == 400 + MIXED_MEDIAN                     # 100 + 300 + imputed
    assert g["avg_bytes"] == pytest.approx((400 + MIXED_MEDIAN) / 3)

    u = mart[(date(2024, 1, 5), "10.0.0.2")]                          # status UNKNOWN is not an error
    assert (u["total_events"], u["error_events"], u["total_bytes"]) == (1, 0, 500)
    d = mart[(date(2024, 3, 1), "10.0.0.4")]                          # the kept duplicate carries the TIMEOUT
    assert (d["total_events"], d["error_events"]) == (1, 1)
    assert_mart_matches_staging(db)


# ---- data-quality report -----------------------------------------------------------------------

def test_report_shows_counts_and_no_row_values(db, full_run, mixed_csv, tmp_path):
    text = build_report(db, full_run)
    assert "- none" in text and "DUPLICATE_RECORD" in text
    assert "10.0.0.1" not in text and "192.168.1.256" not in text
    out = tmp_path / "dq.md"
    assert main(["report", "--file", str(mixed_csv), "--out", str(out)]) == EXIT_OK
    assert out.read_text(encoding="utf-8").startswith("# Data-quality report")
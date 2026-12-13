"""End-to-end tests on small hand-built batches, one isolated schema per test.

The first four tests are the ones the assignment requires. They run after replays on purpose,
because a pipeline that is only clean after the first run proves little."""
from __future__ import annotations

from datetime import date, datetime

import pytest

from helpers import (EXPECTED_REJECTS, MIXED_MART_ROWS, MIXED_MEDIAN, MIXED_REJECTED, MIXED_STAGED,
                     MIXED_TOTAL, assert_mart_matches_staging, scalar, snapshot)
from netlogs.cli import main
from netlogs.db import EXIT_OK
from netlogs.report import build_report


# ---------------------------------------------------------------------------
# Required: no duplicates in the mart
# ---------------------------------------------------------------------------

def test_mart_and_staging_have_no_duplicate_keys(db, mixed_csv, full_run, late_csv):
    assert main(["run", "--file", str(mixed_csv), "--force"]) == EXIT_OK
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    assert scalar(db, """SELECT count(*) FROM (SELECT 1 FROM mart_daily_network_stats
                         GROUP BY event_date, src_ip HAVING count(*) > 1) d""") == 0
    assert scalar(db, """SELECT count(*) FROM (SELECT 1 FROM stg_network_logs
                         GROUP BY batch_id, event_ts, src_ip, dst_ip, port HAVING count(*) > 1) d""") == 0
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") == MIXED_MART_ROWS + 1  # late batch adds one IP


# ---------------------------------------------------------------------------
# Required: no invalid or out-of-range timestamps
# ---------------------------------------------------------------------------

def test_no_invalid_or_out_of_range_timestamps_downstream(db, full_run):
    assert scalar(db, """SELECT count(*) FROM stg_network_logs
                         WHERE event_ts < TIMESTAMP '2024-01-01' OR event_ts >= TIMESTAMP '2025-01-01'""") == 0
    assert scalar(db, """SELECT count(*) FROM mart_daily_network_stats
                         WHERE event_date < DATE '2024-01-01' OR event_date > DATE '2024-12-31'""") == 0
    # the last second of the contract range is valid and must survive
    assert scalar(db, "SELECT max(event_ts) FROM stg_network_logs") == datetime(2024, 12, 31, 23, 59, 59)
    # the bad values were quarantined and not lost
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs WHERE rejection_reason IN "
                      "('INVALID_TIMESTAMP', 'TIMESTAMP_OUT_OF_RANGE')") == 5


# ---------------------------------------------------------------------------
# Required: no negative bytes
# ---------------------------------------------------------------------------

def test_no_negative_bytes_downstream(db, full_run):
    assert scalar(db, "SELECT count(*) FROM stg_network_logs WHERE bytes < 0") == 0
    assert scalar(db, "SELECT count(*) FROM stg_network_logs WHERE bytes IS NULL") == 0
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats "
                      "WHERE total_bytes < 0 OR avg_bytes < 0") == 0
    # the negative value is still in raw, and its row is in quarantine
    assert scalar(db, "SELECT count(*) FROM raw_network_logs WHERE bytes LIKE '-%'") == 1
    assert scalar(db, "SELECT rejection_reason FROM rejected_network_logs WHERE source_record_id = 9") == "NEGATIVE_BYTES"


# ---------------------------------------------------------------------------
# Required: re-running creates no duplicates and changes nothing in any layer
# ---------------------------------------------------------------------------

def test_rerun_is_idempotent_in_every_layer(db, mixed_csv, full_run):
    path = str(mixed_csv)
    baseline = snapshot(db)
    replays = [
        ["run", "--file", path],                          # nothing to do
        ["ingest", "--file", path],                       # known file, no-op
        ["run", "--file", path, "--force"],               # every step again
        ["run", "--file", path, "--from-step", "clean"],  # rebuild staging, quarantine, mart
        ["run", "--file", path, "--from-step", "aggregate"],
    ]
    for argv in replays:
        assert main(argv) == EXIT_OK
        assert snapshot(db) == baseline, argv
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 1


# ---------------------------------------------------------------------------
# Golden counts on the mixed fixture (every number is derivable from helpers.mixed_rows)
# ---------------------------------------------------------------------------

def test_mixed_batch_counts_reconcile(db, full_run):
    bid = full_run
    raw = scalar(db, "SELECT count(*) FROM raw_network_logs")
    staged = scalar(db, "SELECT count(*) FROM stg_network_logs")
    rejected = scalar(db, "SELECT count(*) FROM rejected_network_logs")
    assert (raw, staged, rejected) == (MIXED_TOTAL, MIXED_STAGED, MIXED_REJECTED)
    assert raw == staged + rejected
    assert scalar(db, "SELECT raw_row_count FROM etl_batches WHERE batch_id = %s", (bid,)) == MIXED_TOTAL

    reasons = {r["rejection_reason"]: r["n"] for r in db.execute(
        "SELECT rejection_reason, count(*) AS n FROM rejected_network_logs GROUP BY 1").fetchall()}
    assert reasons == EXPECTED_REJECTS


def test_mixed_batch_row_level_decisions(db, full_run):
    rej = {r["source_record_id"]: r for r in db.execute(
        "SELECT source_record_id, rejection_reason, kept_source_record_id FROM rejected_network_logs").fetchall()}
    # the copy with a status wins, the empty-status copy is the duplicate
    assert rej[7]["rejection_reason"] == "DUPLICATE_RECORD" and rej[7]["kept_source_record_id"] == 8
    # dedupe runs after validation, so a negative-bytes row never knocks out its valid twin
    assert rej[9]["rejection_reason"] == "NEGATIVE_BYTES"
    assert 8 not in rej and 10 not in rej

    stg = {r["source_record_id"]: r for r in db.execute(
        "SELECT source_record_id, bytes, bytes_imputed, status FROM stg_network_logs").fetchall()}
    assert stg[3]["bytes_imputed"] and stg[3]["bytes"] == MIXED_MEDIAN
    assert stg[3]["status"] == "RESET"                        # trimmed and upper-cased
    assert stg[4]["status"] == "UNKNOWN" and not stg[4]["bytes_imputed"]
    assert stg[8]["status"] == "TIMEOUT"
    assert sum(1 for r in stg.values() if r["bytes_imputed"]) == 1

    # raw is stored as read, and quarantine keeps the original values
    assert scalar(db, "SELECT bytes FROM raw_network_logs WHERE source_record_id = 3") == ""
    assert scalar(db, "SELECT src_ip FROM raw_network_logs WHERE source_record_id = 16") == ""
    assert scalar(db, "SELECT original_record ->> 'dst_ip' FROM rejected_network_logs "
                      "WHERE source_record_id = 17") == "192.168.1.256"


def test_mixed_batch_validation_metrics(db, full_run):
    m = {r["metric"]: r for r in db.execute(
        "SELECT metric, value, severity FROM etl_dq_metrics WHERE batch_id = %s", (full_run,)).fetchall()}
    expected = {"total_records": MIXED_TOTAL, "ts_empty": 1, "ts_invalid": 2, "ts_out_of_range": 2,
                "missing_ip": 1, "invalid_ip": 1, "invalid_port": 2, "missing_bytes": 1, "negative_bytes": 1,
                "missing_status": 2, "duplicates_raw_key": 2, "duplicates_among_valid": 1,
                "rows_failing_row_checks": MIXED_REJECTED - 1,
                "bytes_imputed": 1, "status_unknown": 1}
    for name, value in expected.items():
        assert m[name]["value"] == value, name
    assert float(m["bad_timestamp_rate"]["value"]) == pytest.approx(5 / MIXED_TOTAL, abs=1e-6)
    assert m["bad_timestamp_rate"]["severity"] == "OK"
    assert m["clean_ratio"]["severity"] == "OK"


def test_mart_aggregates_multi_event_groups(db, full_run):
    mart = {(r["event_date"], r["src_ip"]): r for r in db.execute(
        "SELECT * FROM mart_daily_network_stats").fetchall()}
    assert len(mart) == MIXED_MART_ROWS
    assert sum(r["total_events"] for r in mart.values()) == MIXED_STAGED

    g = mart[(date(2024, 1, 5), "10.0.0.1")]          # rows 1, 2, 3
    assert g["total_events"] == 3
    assert g["error_events"] == 2                     # TIMEOUT and RESET
    assert g["total_bytes"] == 400 + MIXED_MEDIAN     # 100 + 300 + imputed
    assert g["avg_bytes"] == pytest.approx((400 + MIXED_MEDIAN) / 3)

    u = mart[(date(2024, 1, 5), "10.0.0.2")]          # row 4, status UNKNOWN is not an error
    assert (u["total_events"], u["error_events"], u["total_bytes"]) == (1, 0, 500)

    d = mart[(date(2024, 3, 1), "10.0.0.4")]          # kept duplicate carries the real TIMEOUT
    assert (d["total_events"], d["error_events"]) == (1, 1)

    assert (date(2024, 12, 31), "10.0.0.3") in mart
    assert_mart_matches_staging(db)


# ---------------------------------------------------------------------------
# Late-arriving data and re-cleaning
# ---------------------------------------------------------------------------

def test_late_batch_only_touches_its_own_dates(db, full_run, late_csv):
    def computed_at():
        return {(r["event_date"], r["src_ip"]): r["computed_at"] for r in db.execute(
            "SELECT event_date, src_ip, computed_at FROM mart_daily_network_stats").fetchall()}

    before = computed_at()
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    after = computed_at()

    touched = {date(2024, 1, 5), date(2024, 7, 1)}
    for key, stamp in before.items():
        if key[0] not in touched:
            assert after[key] == stamp, key           # untouched dates were not rewritten

    g = db.execute("SELECT total_events, error_events FROM mart_daily_network_stats "
                   "WHERE event_date = DATE '2024-01-05' AND src_ip = '10.0.0.1'").fetchone()
    assert g == {"total_events": 4, "error_events": 3}
    assert (date(2024, 7, 1), "10.0.0.9") in after
    assert_mart_matches_staging(db)

    dates = scalar(db, """SELECT details -> 'affected_dates' FROM etl_step_runs
                          WHERE step = 'aggregate' ORDER BY run_id DESC LIMIT 1""")
    assert dates == ["2024-01-05", "2024-07-01"]


def test_mart_equals_full_recompute_after_several_batches(db, mixed_csv, full_run, late_csv):
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    assert main(["run", "--file", str(mixed_csv), "--force"]) == EXIT_OK
    assert_mart_matches_staging(db)


def test_reclean_that_drops_a_date_removes_it_from_the_mart(db, mixed_csv, full_run):
    # Row 5 is the only event on 2024-02-10. Breaking its timestamp in raw simulates a rule change
    # that rejects it, so that date has to disappear from the mart on the next run.
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats WHERE event_date = DATE '2024-02-10'") == 1
    db.execute('UPDATE raw_network_logs SET "timestamp" = %s WHERE batch_id = %s AND source_record_id = 5',
               ("garbage", full_run))
    assert main(["run", "--file", str(mixed_csv), "--from-step", "clean"]) == EXIT_OK
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats WHERE event_date = DATE '2024-02-10'") == 0
    assert scalar(db, "SELECT rejection_reason FROM rejected_network_logs "
                      "WHERE source_record_id = 5") == "INVALID_TIMESTAMP"
    assert_mart_matches_staging(db)


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------

def test_report_shows_counts_and_no_row_values(db, full_run, mixed_csv, tmp_path):
    text = build_report(db, full_run)
    assert "## Alerts" in text and "- none" in text
    assert "DUPLICATE_RECORD" in text and "bytes_imputed" in text
    assert "10.0.0.1" not in text and "192.168.1.256" not in text

    out = tmp_path / "reports" / "dq.md"
    assert main(["report", "--file", str(mixed_csv), "--out", str(out)]) == EXIT_OK
    assert out.read_text(encoding="utf-8").startswith("# Data-quality report")


def test_report_for_unknown_batch_fails_cleanly(db):
    assert main(["report", "--batch-id", "0" * 64]) == 1

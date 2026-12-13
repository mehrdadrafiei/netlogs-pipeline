"""Failure, resume and guard-rail behaviour through the CLI entry point.

Failures are injected with NETLOGS_FAIL_AT=<step>:<point>. The hooks fire after a step's SQL has run
and before its transaction commits, so every one of these tests also checks that a step is atomic."""
from __future__ import annotations

import pytest

from helpers import (MIXED_REJECTED, MIXED_STAGED, assert_mart_matches_staging, gate_rows, row, scalar, snapshot,
                     step_counts, write_csv)
from netlogs.cli import main
from netlogs.db import (EXIT_FAILED, EXIT_GATE_STOP, EXIT_LOCKED, EXIT_OK, connect, first_stale_step,
                        latest_status, pipeline_lock)
from netlogs.ingest import file_sha256


# ---------------------------------------------------------------------------
# Resume and staleness
# ---------------------------------------------------------------------------

def test_plain_rerun_after_a_noop_ingest_does_nothing(db, mixed_csv, full_run):
    path = str(mixed_csv)
    before = scalar(db, "SELECT count(*) FROM etl_step_runs")
    assert main(["ingest", "--file", path]) == EXIT_OK            # logs one skipped SUCCEEDED row
    assert first_stale_step(db, full_run) is None
    assert main(["run", "--file", path]) == EXIT_OK
    assert scalar(db, "SELECT count(*) FROM etl_step_runs") == before + 1   # only that ingest row


@pytest.mark.parametrize("step, stale", [("validate", "clean"), ("clean", "aggregate"), ("aggregate", "load")])
def test_rerunning_a_step_makes_the_next_one_stale(db, mixed_csv, full_run, step, stale):
    baseline = snapshot(db)
    assert main([step, "--file", str(mixed_csv)]) == EXIT_OK
    assert first_stale_step(db, full_run) == stale
    assert main(["run", "--file", str(mixed_csv)]) == EXIT_OK     # picks the stale step up
    assert first_stale_step(db, full_run) is None
    assert snapshot(db) == baseline


def test_unknown_batch_starts_at_ingest(db):
    assert first_stale_step(db, "0" * 64) == "ingest"


# ---------------------------------------------------------------------------
# Timestamp gate
# ---------------------------------------------------------------------------

def test_gate_stops_the_pipeline_and_blocks_clean(db, tmp_path):
    path = write_csv(tmp_path / "bad.csv", gate_rows(bad=2, total=12))   # 16.7 percent bad
    bid = file_sha256(path)
    assert main(["run", "--file", str(path)]) == EXIT_GATE_STOP

    ledger = db.execute("SELECT status, error FROM etl_step_runs WHERE step = 'validate'").fetchone()
    assert ledger["status"] == "FAILED" and ledger["error"].startswith("GATE_STOP")
    metric = db.execute("SELECT severity FROM etl_dq_metrics WHERE batch_id = %s AND metric = 'bad_timestamp_rate'",
                        (bid,)).fetchone()
    assert metric["severity"] == "STOP"                           # committed even though the step failed

    assert main(["clean", "--file", str(path)]) == EXIT_FAILED    # refuses, validate did not succeed
    assert main(["run", "--file", str(path)]) == EXIT_GATE_STOP   # and a plain re-run stops again
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == 0


@pytest.mark.parametrize("bad, expected", [(5, EXIT_OK), (6, EXIT_GATE_STOP)])
def test_gate_triggers_only_strictly_above_five_percent(db, tmp_path, bad, expected):
    path = write_csv(tmp_path / "edge.csv", gate_rows(bad=bad, total=100))
    assert main(["run", "--file", str(path)]) == expected


# ---------------------------------------------------------------------------
# Single writer
# ---------------------------------------------------------------------------

def test_a_second_run_exits_4_while_the_lock_is_held(db, mixed_csv):
    with connect() as holder, pipeline_lock(holder):
        assert main(["ingest", "--file", str(mixed_csv)]) == EXIT_LOCKED
        assert main(["run", "--file", str(mixed_csv)]) == EXIT_LOCKED
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 0
    assert main(["run", "--file", str(mixed_csv)]) == EXIT_OK     # free again once the holder is gone


# ---------------------------------------------------------------------------
# Ingest failures leave nothing behind
# ---------------------------------------------------------------------------

def test_ragged_row_fails_the_whole_batch(db, tmp_path):
    rows = [row("2024-06-15 01:00:00", "10.1.0.1", "10.1.1.1", 80, 10),
            ["2024-06-15 01:00:01", "10.1.0.2", "10.1.1.1", "80"]]       # four fields instead of nine
    path = write_csv(tmp_path / "ragged.csv", rows)
    assert main(["ingest", "--file", str(path)]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 0
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 0
    assert latest_status(db, file_sha256(path), "ingest") == "FAILED"


def test_wrong_header_fails_the_batch(db, tmp_path):
    path = write_csv(tmp_path / "header.csv", [row("2024-06-15 01:00:00", "10.1.0.1", "10.1.1.1", 80, 10)],
                     header=["ts", "src_ip", "dst_ip", "port", "bytes", "protocol", "status", "label", "anomaly_type"])
    assert main(["ingest", "--file", str(path)]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 0


def test_missing_file_fails_without_a_ledger_row(db, tmp_path):
    assert main(["ingest", "--file", str(tmp_path / "nope.csv")]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM etl_step_runs") == 0


def test_failure_after_copy_rolls_the_load_back(db, mixed_csv, monkeypatch):
    monkeypatch.setenv("NETLOGS_FAIL_AT", "ingest:after_copy")
    assert main(["ingest", "--file", str(mixed_csv)]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 0
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 0

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    assert main(["ingest", "--file", str(mixed_csv)]) == EXIT_OK
    assert scalar(db, "SELECT raw_row_count FROM etl_batches") == scalar(db, "SELECT count(*) FROM raw_network_logs")


# ---------------------------------------------------------------------------
# Failure injection in the later steps
# ---------------------------------------------------------------------------

def test_failed_first_clean_leaves_no_partial_state(db, mixed_csv, monkeypatch):
    path = str(mixed_csv)
    bid = file_sha256(mixed_csv)
    assert main(["ingest", "--file", path]) == EXIT_OK
    assert main(["validate", "--file", path]) == EXIT_OK

    monkeypatch.setenv("NETLOGS_FAIL_AT", "clean:after_sql")
    assert main(["clean", "--file", path]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == 0
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs") == 0
    failed = db.execute("SELECT status, error FROM etl_step_runs WHERE step = 'clean'").fetchone()
    assert failed["status"] == "FAILED" and "injected failure at clean:after_sql" in failed["error"]
    assert main(["aggregate", "--file", path]) == EXIT_FAILED     # downstream refuses to run

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    assert main(["run", "--file", path]) == EXIT_OK               # resumes at clean
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == MIXED_STAGED
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs") == MIXED_REJECTED
    assert step_counts(db) == {"ingest": 1, "validate": 1, "clean": 1, "aggregate": 1, "load": 1}
    assert latest_status(db, bid, "clean") == "SUCCEEDED"


def test_failed_reclean_keeps_the_previous_output(db, mixed_csv, full_run, monkeypatch):
    # clean starts by deleting the batch's old output, so this shows the delete rolls back too
    path = str(mixed_csv)
    baseline = snapshot(db)
    monkeypatch.setenv("NETLOGS_FAIL_AT", "clean:after_sql")
    assert main(["clean", "--file", path]) == EXIT_FAILED
    assert snapshot(db) == baseline

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    assert first_stale_step(db, full_run) == "clean"
    assert main(["run", "--file", path]) == EXIT_OK
    assert snapshot(db) == baseline


def test_failed_aggregate_resumes_without_redoing_earlier_steps(db, mixed_csv, monkeypatch):
    path = str(mixed_csv)
    monkeypatch.setenv("NETLOGS_FAIL_AT", "aggregate:after_sql")
    assert main(["run", "--file", path]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM mart_batch_work") == 0
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") == 0
    assert step_counts(db, "FAILED") == {"aggregate": 1}

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    assert main(["run", "--file", path]) == EXIT_OK
    assert step_counts(db) == {"ingest": 1, "validate": 1, "clean": 1, "aggregate": 1, "load": 1}
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") > 0


def test_failed_load_leaves_the_old_mart_untouched_and_resumes(db, full_run, late_csv, monkeypatch):
    # The late batch touches dates that already have mart rows. A failure right after the swap must
    # roll the delete and the insert back together, so readers keep seeing the old numbers.
    path = str(late_csv)
    old_mart = snapshot(db)["mart"]

    monkeypatch.setenv("NETLOGS_FAIL_AT", "load:after_sql")
    assert main(["run", "--file", path]) == EXIT_FAILED
    assert snapshot(db)["mart"] == old_mart

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    late_id = file_sha256(late_csv)
    assert first_stale_step(db, late_id) == "load"
    assert main(["run", "--file", path]) == EXIT_OK
    assert snapshot(db)["mart"] != old_mart
    assert scalar(db, "SELECT total_events FROM mart_daily_network_stats "
                      "WHERE event_date = DATE '2024-01-05' AND src_ip = '10.0.0.1'") == 4
    assert_mart_matches_staging(db)


# ---------------------------------------------------------------------------
# Retracting a batch, the procedure in docs/RUNBOOK.md
# ---------------------------------------------------------------------------

def test_retract_a_batch_with_the_runbook_steps(db, full_run, late_csv):
    mart_before = snapshot(db)["mart"]
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    assert snapshot(db)["mart"] != mart_before
    late_id = file_sha256(late_csv)

    # Remove the batch's staging and quarantine rows, then recompute the dates it touched.
    # aggregate remembers those dates from its previous run, so no staging rows are needed for them.
    db.execute("DELETE FROM stg_network_logs WHERE batch_id = %s", (late_id,))
    db.execute("DELETE FROM rejected_network_logs WHERE batch_id = %s", (late_id,))
    assert main(["aggregate", "--batch-id", late_id]) == EXIT_OK
    assert main(["load", "--batch-id", late_id]) == EXIT_OK

    assert snapshot(db)["mart"] == mart_before        # back to exactly the state before the late batch
    assert_mart_matches_staging(db)
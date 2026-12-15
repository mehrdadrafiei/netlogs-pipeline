"""Gate, failure recovery, late data and bad input, through the CLI entry point. Failures are injected with
NETLOGS_FAIL_AT=<step>:<point>, which fires after the step's SQL has run and before its transaction commits."""
from __future__ import annotations

from datetime import date

import pytest

from helpers import (HEADER, MIXED_MART_ROWS, MIXED_REJECTED, MIXED_STAGED, assert_mart_matches_staging,
                     filler_rows, gate_rows, row, scalar, snapshot, step_counts, write_csv)
from netlogs.cli import main
from netlogs.db import (EXIT_FAILED, EXIT_GATE_STOP, EXIT_LOCKED, EXIT_OK, InjectedFailure, connect,
                        latest_status, pipeline_lock)
from netlogs.ingest import file_sha256


def bad_timestamp_csv(tmp_path, bad, total):
    return write_csv(tmp_path / "gate.csv", gate_rows(bad, total))   # total rows, bad of them with an empty timestamp


# ---- the 5 percent timestamp gate --------------------------------------------------------------

@pytest.mark.parametrize("bad, expected", [(5, EXIT_OK), (6, EXIT_GATE_STOP)])
def test_gate_stops_only_above_five_percent(db, tmp_path, bad, expected):
    assert main(["run", "--file", str(bad_timestamp_csv(tmp_path, bad, 100))]) == expected


def test_gate_stop_is_recorded_and_blocks_clean(db, tmp_path):
    path = str(bad_timestamp_csv(tmp_path, 2, 12))                    # 16.7 percent bad
    assert main(["run", "--file", path]) == EXIT_GATE_STOP
    ledger = db.execute("SELECT status, error FROM etl_step_runs WHERE step = 'validate'").fetchone()
    assert ledger["status"] == "FAILED" and ledger["error"].startswith("GATE_STOP")
    assert scalar(db, "SELECT severity FROM etl_dq_metrics WHERE metric = 'bad_timestamp_rate'") == "STOP"
    assert main(["clean", "--file", path]) == EXIT_FAILED             # refuses, validate did not succeed
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == 0


# ---- mid-pipeline failure and recovery ---------------------------------------------------------

@pytest.mark.parametrize("fail_at, stays_empty", [
    ("ingest:after_copy", ["raw_network_logs", "etl_batches"]),
    ("clean:after_sql", ["stg_network_logs", "rejected_network_logs"]),
    ("aggregate:after_sql", ["mart_batch_work", "mart_daily_network_stats"]),
    ("load:after_sql", ["mart_daily_network_stats"]),
])
def test_a_failed_step_leaves_nothing_and_a_retry_completes(db, mixed_csv, monkeypatch, fail_at, stays_empty):
    path = str(mixed_csv)
    monkeypatch.setenv("NETLOGS_FAIL_AT", fail_at)
    assert main(["run", "--file", path]) == EXIT_FAILED
    for table in stays_empty:
        assert scalar(db, f"SELECT count(*) FROM {table}") == 0, table      # the step rolled back completely
    last = db.execute("SELECT status, error FROM etl_step_runs ORDER BY run_id DESC LIMIT 1").fetchone()
    assert last["status"] == "FAILED" and fail_at in last["error"]

    monkeypatch.delenv("NETLOGS_FAIL_AT")
    assert main(["run", "--file", path, "--from-step", fail_at.split(":")[0]]) == EXIT_OK   # retry from the failed step
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == MIXED_STAGED
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs") == MIXED_REJECTED
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") == MIXED_MART_ROWS
    assert_mart_matches_staging(db)


@pytest.mark.parametrize("fail_at", ["clean:after_sql", "load:after_sql"])
def test_a_failed_rerun_keeps_the_previous_output(db, mixed_csv, full_run, monkeypatch, fail_at):
    # clean starts by deleting the batch's old rows and load swaps whole dates. Both must roll back.
    baseline = snapshot(db)
    monkeypatch.setenv("NETLOGS_FAIL_AT", fail_at)
    assert main(["run", "--file", str(mixed_csv), "--from-step", fail_at.split(":")[0]]) == EXIT_FAILED
    assert snapshot(db) == baseline


def test_run_retries_a_transient_failure(db, mixed_csv, monkeypatch):
    # aggregate fails once, as a dropped lock or a deadlock would, and the second attempt succeeds
    fired = []

    def flaky(step, point):
        if (step, point) == ("aggregate", "after_sql") and not fired:
            fired.append(1)
            raise InjectedFailure("transient")

    monkeypatch.setattr("netlogs.aggregate.fail_point", flaky)
    assert main(["run", "--file", str(mixed_csv), "--retries", "1", "--retry-delay", "0"]) == EXIT_OK
    assert step_counts(db, "FAILED") == {"aggregate": 1}              # the failed attempt stays in the ledger
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") == MIXED_MART_ROWS
    assert_mart_matches_staging(db)


def test_retries_are_bounded_and_gate_stops_are_not_retried(db, mixed_csv, tmp_path, monkeypatch):
    monkeypatch.setenv("NETLOGS_FAIL_AT", "clean:after_sql")
    assert main(["run", "--file", str(mixed_csv), "--retries", "2", "--retry-delay", "0"]) == EXIT_FAILED
    assert step_counts(db, "FAILED") == {"clean": 3}                  # 1 attempt + 2 retries, then give up
    gate = str(bad_timestamp_csv(tmp_path, 6, 100))
    assert main(["run", "--file", gate, "--retries", "2", "--retry-delay", "0"]) == EXIT_GATE_STOP
    assert step_counts(db, "FAILED")["validate"] == 1                 # deterministic stop, tried once


# ---- bad input and schema changes --------------------------------------------------------------

@pytest.mark.parametrize("header, rows", [
    (None, [row("2024-06-15 01:00:00", "10.1.0.1", "10.1.1.1", 80, 10), ["2024-06-15 01:00:01", "10.1.0.2"]]),  # ragged row
    (["ts"] + HEADER[1:], [row("2024-06-15 01:00:00", "10.1.0.1", "10.1.1.1", 80, 10)]),                       # renamed column
], ids=["ragged-row", "renamed-column"])
def test_bad_input_fails_the_whole_batch(db, tmp_path, header, rows):
    path = write_csv(tmp_path / "bad.csv", rows, header=header)
    assert main(["ingest", "--file", str(path)]) == EXIT_FAILED
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 0
    assert scalar(db, "SELECT count(*) FROM etl_batches") == 0
    assert latest_status(db, file_sha256(path), "ingest") == "FAILED"


def test_reordered_columns_still_load(db, tmp_path):
    # columns are matched by header name, so a producer that reorders them does not break the load
    path = write_csv(tmp_path / "reordered.csv", [list(reversed(r)) for r in filler_rows(3)], header=HEADER[::-1])
    assert main(["run", "--file", str(path)]) == EXIT_OK
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == 3
    assert scalar(db, "SELECT src_ip FROM stg_network_logs WHERE source_record_id = 1") == "10.9.0.1"


def test_a_second_run_exits_4_while_the_lock_is_held(db, mixed_csv):
    with connect() as holder, pipeline_lock(holder):
        assert main(["run", "--file", str(mixed_csv)]) == EXIT_LOCKED
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 0
    assert main(["run", "--file", str(mixed_csv)]) == EXIT_OK         # free again


# ---- late data, rule changes, retracting a batch -----------------------------------------------

def test_late_batch_recomputes_only_its_own_dates(db, full_run, late_csv):
    def computed_at():
        return {(r["event_date"], r["src_ip"]): r["computed_at"] for r in db.execute(
            "SELECT event_date, src_ip, computed_at FROM mart_daily_network_stats").fetchall()}

    before = computed_at()
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    after = computed_at()

    touched = {date(2024, 1, 5), date(2024, 7, 1)}
    assert all(after[key] == stamp for key, stamp in before.items() if key[0] not in touched)  # others not rewritten
    group = db.execute("SELECT total_events, error_events FROM mart_daily_network_stats "
                       "WHERE event_date = DATE '2024-01-05' AND src_ip = '10.0.0.1'").fetchone()
    assert group == {"total_events": 4, "error_events": 3}            # the late RESET joined the old group
    assert (date(2024, 7, 1), "10.0.0.9") in after
    assert_mart_matches_staging(db)                                   # equals a full recompute


def test_a_rule_change_that_rejects_a_date_removes_it_from_the_mart(db, mixed_csv, full_run):
    # Row 5 is the only event of 2024-02-10. Breaking its timestamp in raw stands in for a rule change that
    # rejects it. After rebuilding from clean the date must be gone from the mart, not left behind.
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats WHERE event_date = DATE '2024-02-10'") == 1
    db.execute('UPDATE raw_network_logs SET "timestamp" = %s WHERE batch_id = %s AND source_record_id = 5',
               ("garbage", full_run))
    assert main(["run", "--file", str(mixed_csv), "--from-step", "clean"]) == EXIT_OK
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats WHERE event_date = DATE '2024-02-10'") == 0
    assert_mart_matches_staging(db)


def test_retract_a_batch_with_the_runbook_steps(db, full_run, late_csv):
    mart_before = snapshot(db)["mart"]
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK
    assert snapshot(db)["mart"] != mart_before
    late_id = file_sha256(late_csv)

    # remove the batch's staging and quarantine rows, then recompute the dates it touched
    db.execute("DELETE FROM stg_network_logs WHERE batch_id = %s", (late_id,))
    db.execute("DELETE FROM rejected_network_logs WHERE batch_id = %s", (late_id,))
    assert main(["aggregate", "--batch-id", late_id]) == EXIT_OK
    assert main(["load", "--batch-id", late_id]) == EXIT_OK
    assert snapshot(db)["mart"] == mart_before                        # exactly the state before the late batch

def test_load_refuses_a_stale_hand_off(db, mixed_csv, full_run, late_csv):
    # The late batch is cleaned, so staging now holds an event on 2024-01-05 that the mixed batch's
    # aggregate never counted. Loading the mixed batch's old hand-off rows would publish stale numbers.
    mart_before = snapshot(db)["mart"]
    for step in ("ingest", "validate", "clean"):
        assert main([step, "--file", str(late_csv)]) == EXIT_OK
    assert main(["load", "--file", str(mixed_csv)]) == EXIT_FAILED
    assert snapshot(db)["mart"] == mart_before                        # the swap rolled back
    assert main(["run", "--file", str(late_csv)]) == EXIT_OK          # the normal path recomputes the dates
    assert_mart_matches_staging(db)

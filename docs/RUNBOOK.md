# Runbook

Commands assume the README setup (`DATABASE_URL`, `PYTHONPATH=src`, optional `NETLOGS_SCHEMA`). `F` is the CSV path.
To inspect tables:

```bash
export PGOPTIONS="-c search_path=$NETLOGS_SCHEMA"
psql "$DATABASE_URL" -c "SELECT run_id, step, status, rows_in, rows_out, rows_rejected, left(error, 60) AS error FROM etl_step_runs ORDER BY run_id"
```

Each section names the test that covers it.

## 1. A step failed or the process was killed

Each step runs in one transaction and writes its `etl_step_runs` row after it ends. A failure rolls the whole step back
(including the delete that `clean` starts with), so no partial data is left, and a killed process leaves no ledger row.
Recovery is a re-run, which is always safe because `run` never skips work:

```bash
python -m netlogs.cli run --file F                        # everything again, ingest is a no-op for known bytes
python -m netlogs.cli run --file F --from-step aggregate  # resume at the failed step
python -m netlogs.cli run --file F --retries 3            # retry a failed step up to 3 times, 5 s apart
```

Retries cover unexpected errors. A gate stop or a precondition error is deterministic and is not retried, and a lost
connection ends the process, so the command is simply re-run. Demonstration with an injected failure:

```bash
export NETLOGS_FAIL_AT=aggregate:after_sql     # also: ingest:after_copy, clean:after_sql, load:after_sql
python -m netlogs.cli run --file F; echo $?    # 1, ingest, validate and clean succeeded
psql "$DATABASE_URL" -c "SELECT count(*) FROM mart_batch_work"   # 0 for a new batch: the failed step left nothing
unset NETLOGS_FAIL_AT
python -m netlogs.cli run --file F --from-step aggregate
```

The hook fires after the step's SQL and before its commit, so a failure in `load` leaves the old mart untouched and a
failure in `clean` keeps the previous staging rows. Tests: `test_a_failed_step_leaves_nothing_and_a_retry_completes`,
`test_a_failed_rerun_keeps_the_previous_output`, `test_run_retries_a_transient_failure`,
`test_retries_are_bounded_and_gate_stops_are_not_retried`.

## 2. The timestamp gate stopped the run (exit 3)

More than 5 percent of rows have an empty, unparseable or out-of-range timestamp. The metrics are committed, `validate`
is logged as `FAILED` with `GATE_STOP: ...`, and `clean` refuses to run. Check `report --file F` and the quarantine
reasons, fix the source and ingest the corrected file as a new batch. Raising `NETLOGS_TS_GATE` is the only override.
Tests: `test_gate_stops_only_above_five_percent`, `test_gate_stop_is_recorded_and_blocks_clean`.

## 3. Late-arriving data and replays

Late events are a new batch. Only the dates they touch are recomputed from all staging batches, then swapped:

```bash
python -m netlogs.cli run --file late_events.csv          # late or backfilled events
python -m netlogs.cli run --file F --from-step clean      # rebuild after a rule change (view or SQL edited)
```

Benchmark: 2,000 rows on 3 September days took about 2 s, scanned 1 of 12 staging partitions and rewrote 2,516 of 260,155
mart rows, and the mart equals a full recompute. A replay gives identical staging, quarantine and mart content (only
`loaded_at`, `rejected_at`, `computed_at` change), and after a rule change dates that lost all of the batch's rows are
refreshed too, because `aggregate` remembers its previous dates. Keys must be new: a file repeating earlier events counts
them twice. Tests: `test_late_batch_recomputes_only_its_own_dates`, `test_rerun_is_idempotent_in_every_layer`,
`test_a_rule_change_that_rejects_a_date_removes_it_from_the_mart`.

## 4. Retract a batch

For a batch loaded by mistake. Raw and the ledger stay as an audit trail.

```bash
psql "$DATABASE_URL" -c "DELETE FROM stg_network_logs WHERE batch_id = '<id>'" \
                     -c "DELETE FROM rejected_network_logs WHERE batch_id = '<id>'"
python -m netlogs.cli aggregate --batch-id <id>      # recompute the dates the batch touched, now without it
python -m netlogs.cli load      --batch-id <id>
```

The mart returns to exactly its earlier state (`test_retract_a_batch_with_the_runbook_steps`). `run --file F` on that
file would bring the batch back. To ingest the same bytes again as a new batch, also delete its rows from
`raw_network_logs`, `etl_step_runs`, `etl_dq_metrics`, `mart_batch_work` and `etl_batches`.

## 5. Observability

- **Logs**: one JSON line per event on stderr (`step_start`, `step_end`, `step_retry`, `dq_threshold_breached`,
  `clean_ratio_below_threshold`, `step_slow`). Ids and counts only, never row values, and error text keeps only its
  first line because database detail lines can contain IP addresses.
- **Ledger**: `etl_step_runs` has one row per step execution, `etl_dq_metrics` the latest metrics per batch.
- **Report**: `report --file F --out reports/dq_report.md` lists alerts, the latest run of each step with attempts,
  quarantine by reason, and every metric with threshold and severity. Counts only, so it is safe to commit.

| signal | threshold | where | effect |
|---|---|---|---|
| bad timestamps (empty, invalid, out of range) / raw rows | above 5 percent | validate | **STOP**, exit 3 |
| staged / raw rows | below 0.5 | clean | WARN, run continues |
| duplicates among valid rows / raw rows | above 10 percent | validate | WARN |
| missing or invalid IPs / raw rows | above 5 percent | validate | WARN |
| invalid ports / raw rows | above 5 percent | validate | WARN |
| step duration | above 300 s (`NETLOGS_SLOW_STEP_SECONDS`) | every step | WARN, `SLOW` in the report |
| any step with status `FAILED` | any | ledger, report | alert, exit 1 or 3 |
| lock held | any | CLI | exit 4, another run is active |

Recommended for production, not implemented: row-count drift against trailing batches, freshness (no batch for N hours),
and a shift in the mix of quarantine reasons, all queryable from `etl_batches` and `rejected_network_logs`. The slowest
step at 1M rows (validate) took about two minutes, so set the latency threshold from measured percentiles per environment.

## 6. Schema evolution and the data contract

- **Contract v1**: nine columns, UTC, timestamps in `[2024-01-01, 2025-01-01)`, composite key
  `timestamp + src_ip + dst_ip + port`, `bytes` not negative (`DATA_DICTIONARY.md`, view `v_raw_parsed`).
- **Input columns**: ingest maps by header name, so a reordered file works, while a missing or extra column fails the
  batch before anything is stored. Adding a column is expand and contract: add it nullable to raw and staging, deploy code
  that reads both shapes, backfill, then enforce.
- **Tables**: `schema.sql` creates but never alters. Ship changes as numbered migration scripts recorded in
  `schema_version`. The view is recreated on every `init-db`, so rule changes apply immediately.
- **Extending the date range** (for example 2025): edit the two range literals in the view, create the partitions, record
  the version. There is no default partition on purpose, so a row outside the contract fails loudly.

  ```sql
  SELECT ensure_month_partition('stg_network_logs'::regclass, m::date)
  FROM generate_series(timestamp '2025-01-01', timestamp '2025-12-01', interval '1 month') AS m;
  -- repeat for mart_daily_network_stats, then INSERT INTO schema_version (version, note) VALUES (2, '...')
  ```

## 7. Security, PII and retention

- IP addresses can be personal data depending on context (GDPR recital 30, CJEU Breyer C-582/14), and pseudonymised
  data stays personal data (recital 26). The legal basis, commonly legitimate interest for security monitoring
  (recital 49), is a question for the data protection officer.
- In place: no IPs or row values in logs, IP columns annotated with comments, counts-only report, credentials only from
  the environment.
- To add with real data: restrict `raw_network_logs` and `rejected_network_logs` (full original rows) to a pipeline role,
  set a retention period on both, expose analysts a mart view with IPs pseudonymised (keyed HMAC) or truncated to /24,
  encrypt backups. About 69 percent of valid source IPs in the sample are private (RFC 1918), so the data looks synthetic,
  but the design assumes real data.

## 8. Concurrency and reset

One advisory lock per command allows a single writer (a second run exits 4). `load` also compares the event count of the
hand-off rows from `aggregate` with staging for the same dates and refuses to swap when they differ, for example when
another batch was cleaned in between. Re-run `aggregate`, then `load`. Test: `test_load_refuses_a_stale_hand_off`.
Production options: a lock per date or partition, compute and swap in one statement, or swap whole partitions.

Reset, development only: `make reset` (needs a dedicated `NETLOGS_SCHEMA`), then `python -m netlogs.cli init-db`.
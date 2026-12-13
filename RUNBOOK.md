# Runbook

Commands assume the setup from the README (`DATABASE_URL`, `PYTHONPATH=src`, optional `NETLOGS_SCHEMA`).
To look at the tables with psql in the same schema:

```bash
export PGOPTIONS="-c search_path=$NETLOGS_SCHEMA"
psql "$DATABASE_URL" -c "SELECT run_id, step, status, rows_in, rows_out, rows_rejected, left(error, 60) AS error FROM etl_step_runs ORDER BY run_id"
```

Every behaviour below is covered by a test, named next to the heading.

## 1. A step failed or the process was killed

Each step runs in one transaction and writes its `etl_step_runs` row after it ends. A failure rolls the whole step
back, including the delete that `clean` starts with, so no partial data is left. A killed process leaves no ledger
row either. Recovery is always the same:

```bash
python -m netlogs.cli run --file data/network_logs_dirty.csv     # resumes at the first failed or stale step
```

Demonstration with an injected failure (`tests/test_recovery.py`, the `failed_*` tests):

```bash
export NETLOGS_FAIL_AT=aggregate:after_sql      # also: ingest:after_copy, clean:after_sql, load:after_sql
python -m netlogs.cli run --file data/network_logs_dirty.csv; echo $?      # 1, ingest/validate/clean succeeded
psql "$DATABASE_URL" -c "SELECT count(*) FROM mart_batch_work"             # 0, the failed step left nothing
unset NETLOGS_FAIL_AT
python -m netlogs.cli run --file data/network_logs_dirty.csv               # resumes at aggregate, nothing is redone
```

The hook fires after the step's SQL has run and before it commits, so a failure in `load` shows that the old mart
stays untouched and a failure in `clean` shows that the previous staging rows survive.

Which step runs next is decided by `first_stale_step`: the first step whose latest run did not succeed, or whose
upstream step finished after it. A repeated ingest of a known file does not count as new input.

## 2. The timestamp gate stopped the run (exit 3)

More than 5 percent of rows have an empty, unparseable or out-of-range timestamp. The metrics are committed, `validate` is
logged as `FAILED` with `GATE_STOP: ...`, and `clean` refuses to run. Look at `python -m netlogs.cli report --file F`
and at the quarantine reasons, fix the source, and ingest the corrected file as a new batch. Raising
`NETLOGS_TS_GATE` is the only override and it is deliberate, there is no flag. Test: `test_gate_*`.

## 3. Late-arriving or backfilled data

Late events are a new batch. Only the dates they touch are recomputed from all staging batches, then swapped:

```bash
python -m netlogs.cli run --file late_events.csv
```

Benchmark evidence (`reports/benchmark.md`): 2,000 rows on 3 days of September, 1.7 s end to end, one of 12
staging partitions executed, 2,516 of 260,155 mart rows rewritten, mart equal to a full recompute. Tests:
`test_late_batch_only_touches_its_own_dates`, `test_mart_equals_full_recompute_after_several_batches`.

Keys must be new. A file that repeats events of an earlier batch counts them twice, because staging is unique per
batch. Events outside 2024 are quarantined as `TIMESTAMP_OUT_OF_RANGE`, see section 7 to extend the contract.

## 4. Replay and rebuild

```bash
python -m netlogs.cli run --file F --force            # validate, clean, aggregate, load again
python -m netlogs.cli run --file F --from-step clean  # from one step on
```

A replay produces identical staging, quarantine and mart content, only `loaded_at`, `rejected_at` and `computed_at`
change. At 1.03M rows the replay checks passed (`scripts/benchmark.py --replay`), and `test_rerun_is_idempotent_in_every_layer`
compares content hashes of every layer after five kinds of re-run. After a rule change (view or SQL edited), run
`run --file F --from-step clean`: dates that lost all of the batch's rows are refreshed too, because `aggregate`
remembers the dates of its previous run (`test_reclean_that_drops_a_date_removes_it_from_the_mart`).

## 5. Retract a batch

For a batch loaded by mistake. Raw and the ledger stay as an audit trail.

```bash
psql "$DATABASE_URL" -c "DELETE FROM stg_network_logs WHERE batch_id = '<id>'" \
                     -c "DELETE FROM rejected_network_logs WHERE batch_id = '<id>'"
python -m netlogs.cli aggregate --batch-id <id>      # recompute the dates the batch touched, now without it
python -m netlogs.cli load      --batch-id <id>
```

The mart returns to exactly the state before the batch (`test_retract_a_batch_with_the_runbook_steps`). Running `run --file F --force` on
that file would bring the batch back. To allow the same bytes to be ingested again as a new batch, also delete its
rows from `raw_network_logs`, `etl_step_runs`, `etl_dq_metrics`, `mart_batch_work` and `etl_batches`.

## 6. Observability

- **Logs**: one JSON line per event on stderr (`step_start`, `step_end` with status, row counts and duration,
  `dq_threshold_breached`, `clean_ratio_below_threshold`, `step_slow`). Ids and counts only, never row values, and error
  text keeps only its first line because database detail lines can contain IP addresses.
- **Ledger**: `etl_step_runs` has one row per step execution, `etl_dq_metrics` the latest quality metrics per batch.
- **Report**: `python -m netlogs.cli report --file F --out reports/dq_report.md` prints alerts, the latest run of each step with
  attempts, quarantine by reason, and every metric with its threshold and severity. Counts only, so it is safe to commit.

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

Not implemented, recommended for production: row-count drift against the trailing batches, freshness (no batch for N
hours), and a shift in the mix of quarantine reasons. All three can be queried from `etl_batches` and
`rejected_network_logs`. At 1M rows the slowest step took 118 s, so the 300 s latency threshold leaves room, but
it should be set from measured percentiles per environment.

## 7. Schema evolution and the data contract

- **Contract v1**: nine columns, UTC, timestamps in `[2024-01-01, 2025-01-01)`, composite key
  `timestamp + src_ip + dst_ip + port`, `bytes` not negative. It lives in `DATA_DICTIONARY.md` and in the view `v_raw_parsed`.
- **Input columns**: ingest maps columns by header name, so a reordered file works. A missing or extra column fails the
  batch before anything is stored. Adding a column is an expand and contract change: add it as nullable to raw and
  staging, deploy code that reads both shapes, backfill, then enforce.
- **Tables**: `schema.sql` uses `IF NOT EXISTS`, so it creates but never alters. Ship changes as numbered migration scripts
  and record them in `schema_version`. The view is dropped and recreated on every `init-db`, so rule changes apply immediately.
- **Extending the date range** (for example to 2025): edit the two range literals in the view, create the partitions, record the version.

  ```sql
  SELECT ensure_month_partition('stg_network_logs'::regclass, m::date)
  FROM generate_series(timestamp '2025-01-01', timestamp '2025-12-01', interval '1 month') AS m;
  -- repeat for mart_daily_network_stats, then INSERT INTO schema_version (version, note) VALUES (2, '...')
  ```

  There is no default partition on purpose: a row outside the contract fails loudly instead of landing unnoticed.

## 8. Security, PII and retention

- IP addresses are personal data depending on context (GDPR recital 30, CJEU Breyer C-582/14), so they are neither
  automatically personal nor exempt. Pseudonymised data stays personal data (recital 26). Security monitoring is commonly
  argued under legitimate interest (recital 49). That is a question for the data protection officer, not a design decision.
- Measures in place: logs hold no IPs or row values, column comments mark IP columns, the report is counts only,
  credentials only come from the environment.
- Measures to add with real data: restrict `raw_network_logs` and `rejected_network_logs` (they hold full original rows)
  to a pipeline role, set a retention period on both, give analysts a mart view with IPs pseudonymised by keyed
  HMAC or truncated to a /24, and encrypt backups.
- About 69 percent of the valid source IPs in the sample are private (RFC 1918), so the data looks synthetic, but the design assumes real data.

## 9. Concurrency, known hazard and production options

One advisory lock per command allows a single writer. The remaining hazard is a `load` run alone long after `aggregate`: if
another batch touched the same dates in between, the hand-off rows are stale. `run` and a fresh `aggregate` avoid it.
Production options, in order of effort: re-check a staging watermark inside `load` and refuse when it moved, lock per date
or partition instead of per command, drop `mart_batch_work` and compute and swap in one statement, or swap whole partitions.

## 10. Reset (development only)

```bash
psql "$DATABASE_URL" -c "DROP SCHEMA IF EXISTS $NETLOGS_SCHEMA CASCADE"   # never with NETLOGS_SCHEMA unset
python -m netlogs.cli init-db
```

# Network logs pipeline

**[Live Demo](https://netlogs-pipeline.ai.studio/)** · **[Architecture & Design](DESIGN.md)**


A batch pipeline for network logs (**CSV → raw → staging + quarantine → daily mart**), built as a small Python CLI
around plain SQL files on PostgreSQL 14+. It validates strictly, quarantines every rejected row with a reason code,
and is idempotent at every layer, so any step or full run can be repeated safely.

```
network_logs_dirty.csv
        │ ingest        raw_network_logs          every cell stored as text, as read
        │ validate      etl_dq_metrics            data-quality counts and the 5% timestamp gate
        │ clean         stg_network_logs          valid, deduplicated, bytes imputed, status normalised
        │               rejected_network_logs     rejected rows with reason code and original JSON
        │ aggregate     mart_batch_work           recompute affected dates from all staging batches
        ▼ load          mart_daily_network_stats  swap those dates in one transaction
```

Scale (1B+ events/day), streaming and trade-offs: [DESIGN.md](DESIGN.md). Recovery, backfill, alert thresholds, schema
evolution and PII: [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Setup

Requires Python 3.10+, PostgreSQL 14+ (tested on 14.25) and the `psql` client (used by `make analytics` and the runbook). Put `network_logs_dirty.csv` in `data/` (git-ignored,
never committed).

```bash
make db-up                                  # PostgreSQL 14 in Docker, skip if you already have one
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt   # psycopg 3, pytest
export PYTHONPATH=src
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs
export NETLOGS_SCHEMA=netlogs_dev           # optional: isolate all objects in one schema
```

| variable | default | meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection URL |
| `NETLOGS_SCHEMA` | none | isolate every object in this schema (created by `init-db`) |
| `NETLOGS_TS_GATE` | `0.05` | stop when the bad-timestamp share exceeds this |
| `NETLOGS_MIN_CLEAN_RATIO` | `0.5` | warn (never stop) when `staged / raw` falls below this |
| `NETLOGS_SLOW_STEP_SECONDS` | `300` | warn when a step takes longer |
| `NETLOGS_FAIL_AT` | unset | failure-injection hook `<step>:<point>`, see the runbook |

## Run

```bash
python -m netlogs.cli init-db                                   # tables, functions, view, 2024 partitions
python -m netlogs.cli run --file data/network_logs_dirty.csv    # ingest -> validate -> clean -> aggregate -> load
python -m netlogs.cli report --file data/network_logs_dirty.csv --out reports/dq_report.md
make analytics                                                  # Q1, Q2, Q3 (sql/analytics.sql)
```

`run` prints the `batch_id` on stdout and JSON log lines (ids and counts, never row values) on stderr. Each step can
also run alone and checks that its predecessor succeeded:

```bash
python -m netlogs.cli ingest   --file F
python -m netlogs.cli validate --file F      # or --batch-id <sha256>; same for clean, aggregate, load
python -m netlogs.cli test                   # pytest suite
```

Exit codes: `0` ok, `1` step or command failed, `2` bad arguments or config, `3` stopped by the timestamp gate,
`4` another run holds the lock.

Expected result for `network_logs_dirty.csv`: 10,300 raw rows, **9,382 staged, 918 rejected** (duplicate 287, invalid
timestamp 190, invalid port 125, out of range 100, invalid IP 85, missing IP 81, negative bytes 50), 35 imputed `bytes`
values (median 5,187,972), 9,382 mart rows over 366 dates.

## Re-running a batch

A batch is identified by the SHA-256 of the file's bytes. Every step is atomic and idempotent: a failed step rolls back
completely and a re-run leaves identical output.

| goal | command | effect |
|---|---|---|
| repeat a full run | `run --file F` | all steps again, identical results (`ingest` is a no-op for known bytes) |
| retry after a failure | `run --file F --from-step aggregate` | resumes at that step |
| retry automatically | `run --file F --retries 3` | retries a failed step up to 3 times, 5 s apart (`--retry-delay`) |
| rebuild after a rule change | `run --file F --from-step clean` | rebuilds staging, quarantine and mart, including dates that lost all rows |
| load late events | `run --file NEW` | new batch, recomputes only the dates it touches |

| layer | table | unique key | strategy |
|---|---|---|---|
| raw | `raw_network_logs`, `etl_batches` | `batch_id` (+ `source_record_id`) | `INSERT ... ON CONFLICT DO NOTHING` on the batch, `COPY` only when new |
| staging | `stg_network_logs` | `batch_id` + `event_ts`, `src_ip`, `dst_ip`, `port` | delete the batch's rows and rebuild from raw in one transaction |
| quarantine | `rejected_network_logs` | `batch_id` + `source_record_id` | deleted and rebuilt in the same `clean` transaction |
| mart | `mart_daily_network_stats` | `event_date` + `src_ip` | delete affected dates, insert recomputed rows, one transaction (groups that disappeared go away) |

## Tests

```bash
export TEST_DATABASE_URL=$DATABASE_URL
python -m netlogs.cli test          # extra arguments go to pytest, e.g. test -x -k recovery
```

Without `TEST_DATABASE_URL` the database tests are skipped. Each test creates and drops its own schema.

| file | covers |
|---|---|
| `test_pipeline.py` | the four required checks (no duplicate mart keys, no bad timestamps, no negative bytes, idempotent re-runs), validation counts, cleaning and quarantine, aggregation, report |
| `test_recovery.py` | 5% gate, failure injection and retry, `--retries`, rollback of a failed re-run, stale `load` guard, bad input, advisory lock, late batch, rule change, batch retraction |
| `test_analytics.py` | Q1, Q2, Q3 (tie-breaking, C collation, rank gaps, calendar spine) |
| `test_parsing.py` | the SQL parsers (`parse_ts_strict`, `parse_int_strict`, `is_ipv4`) and `bytes` edge cases |
| `test_golden_real_csv.py` | exact numbers on `network_logs_dirty.csv` (skipped when the file is absent) |

## Performance

`make bench` (`scripts/benchmark.py --replay`) runs 1.03M synthetic rows end to end in about **232 s
(4,441 rows/s)** with all verification and replay checks passing, and a 2,000-row late batch on 3 dates in about **2 s**,
scanning 1 of 12 staging partitions. Timings, sizes and `EXPLAIN ANALYZE` are in `reports/benchmark.md`.

## Layout

```
Makefile      helpers the CLI does not cover: db-up analytics bench reset
sql/          schema.sql  cleaning.sql  aggregation.sql  analytics.sql
src/netlogs/  cli.py  db.py  ingest.py  validate.py  clean.py  aggregate.py  report.py
tests/        pytest suite
scripts/      gen_synthetic.py  benchmark.py
docs/         RUNBOOK.md
reports/      dq_report.md  benchmark.md   (counts and timings only)
```

## Assumptions and decisions

1. **Batches are disjoint increments.** Re-ingesting identical bytes is a no-op under any filename, but a different
   file repeating earlier events counts them twice. Mistaken batches can be retracted (runbook).
2. **Raw preserves input as text.** Empty cells are stored as `''`. Columns are mapped by header name, wrong headers or
   ragged rows fail the whole batch, blank lines are skipped and counted.
3. **One parsing view, `v_raw_parsed`**, read by both `validate` and `clean`, so metrics and quarantine cannot drift.
   Parsers never raise: regex guards and nested `CASE` (SQL `AND` does not short-circuit), `NUMERIC` range checks before
   narrowing, strict IPv4 octet regexes instead of `::inet` (which accepts `192.168.1`).
4. **Timestamp contract and rejection precedence.** Valid means strict `YYYY-MM-DD HH:MM:SS` in
   `[2024-01-01, 2025-01-01)`, stored as `timestamp` (UTC by contract). One reason per row, in order: timestamp,
   `MISSING_REQUIRED_FIELD`, `INVALID_IP`, `INVALID_PORT`, `NEGATIVE_BYTES`.
5. **Deduplication runs after row validation**, so an invalid row cannot knock out its valid twin (rows 6107 and 8879 in
   the provided file). Among duplicates a copy with a status wins, then the lowest `source_record_id`, so a real
   `TIMEOUT` or `RESET` is not turned into `UNKNOWN`.
6. **Bytes imputation uses the staged batch median** (`percentile_disc(0.5)`, an exact integer) over valid staged rows.
   Empty, non-integer or larger-than-`BIGINT` values are imputed. The median over all raw non-negative values is logged
   next to it. Negative values are quarantined.
7. **Status and error events.** Status is trimmed and upper-cased, empty becomes `UNKNOWN`. Error events are exactly
   `TIMEOUT` and `RESET`.
8. **Gate and clean ratio.** The pipeline stops (exit 3) when empty, invalid and out-of-range timestamps exceed 5% of raw
   rows, and `validate` commits its metrics first. A clean ratio below 0.5 only logs a warning.
9. **Recompute-and-swap mart.** Affected dates are recomputed from all staging batches and swapped atomically.
   `mart_batch_work` is the hand-off between `aggregate` and `load`, and `load` refuses to swap when staging changed
   since `aggregate`. `src_ip` ties in Q1 and Q2 use `COLLATE "C"` so results do not depend on the locale.
10. **PostgreSQL, not SQLite**: native partitioning, `percentile_disc`, `FILTER`, range windows, advisory locks.
    SQL files are split on `;`, so SQL comments must not contain semicolons.

## Notes on the provided dataset

- "Missing timestamp (~190)" and "invalid timestamp (~190)" are the same 190 rows (62 empty, 128 unparseable). "Missing
  IP (~166)" and "invalid IP (~166)" are one group (81 + 85). "Missing bytes (~454)" counts empty cells across six
  columns, `bytes` itself has 35.
- Duplicates by raw key are 288 rows, 287 among otherwise valid rows (one duplicate pair has a negative-bytes twin).
- `2024-13-45 25:70:70` (30 rows) appears in the CSV though the spec does not list it, and `port` contains `'abc'`.
- `anomaly_type` aligns weakly with `label` (386 benign rows have an anomaly type, 479 of 495 malicious rows have none),
  so both columns stay in raw only.
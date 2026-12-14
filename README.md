# Network logs pipeline

A batch pipeline for network logs (**CSV → raw → staging + quarantine → daily mart**) built as a small
Python CLI around plain SQL files on PostgreSQL 14+. It validates strictly, quarantines every rejected row
with a reason code, and is idempotent at every layer so any step or full run can be repeated safely.

```
network_logs_dirty.csv
        │ ingest        raw_network_logs          every cell stored as text, as read
        │ validate      etl_dq_metrics            data-quality counts and the 5% timestamp gate
        │ clean         stg_network_logs          valid, deduplicated, bytes imputed, status normalised
        │               rejected_network_logs     rejected rows with reason code and original JSON
        │ aggregate     mart_batch_work           recompute affected dates from all staging batches
        ▼ load          mart_daily_network_stats  swap those dates in one transaction
```

Architecture, scale to 1B+ events/day, streaming, and trade-offs are in [DESIGN.md](DESIGN.md). Failure
recovery, backfill, alert thresholds, schema evolution, and PII controls are in [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Prerequisites

- Python 3.10+
- PostgreSQL 14+ (tested on 14.25; Docker is optional)
- `network_logs_dirty.csv` placed in `data/` (git-ignored, never committed)

## Setup

```bash
# 1. PostgreSQL 14 (skip if you already have one)
docker run --name netlogs-pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=netlogs -p 5432:5432 -d postgres:14
until docker exec netlogs-pg pg_isready -h 127.0.0.1 -U postgres -d netlogs; do sleep 1; done

# 2. Python dependencies (psycopg 3 and pytest)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 3. Configuration (environment variables only; no .env loader)
export PYTHONPATH=src
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs
export NETLOGS_SCHEMA=netlogs_dev      # optional: isolate all objects in one schema
mkdir -p data && cp /path/to/network_logs_dirty.csv data/
```

| variable | default | meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection URL |
| `NETLOGS_SCHEMA` | none | isolate every object in this schema (created by `init-db`) |
| `NETLOGS_TS_GATE` | `0.05` | stop when bad-timestamp share exceeds this threshold |
| `NETLOGS_MIN_CLEAN_RATIO` | `0.5` | warn (never stop) when `staged / raw` falls below this |
| `NETLOGS_SLOW_STEP_SECONDS` | `300` | warn when a step takes longer than this |
| `NETLOGS_FAIL_AT` | unset | failure-injection hook (`<step>:<point>`), see `docs/RUNBOOK.md` |

## Run

```bash
python -m netlogs.cli init-db                                   # tables, functions, view, 2024 partitions
python -m netlogs.cli run --file data/network_logs_dirty.csv    # ingest -> validate -> clean -> aggregate -> load
python -m netlogs.cli report --file data/network_logs_dirty.csv --out reports/dq_report.md
PGOPTIONS="-c search_path=$NETLOGS_SCHEMA" psql "$DATABASE_URL" -f sql/analytics.sql   # Q1, Q2, Q3
```

`run` prints `batch_id` on stdout and JSON log lines (counts and IDs only, never row values) on stderr.
Each step can also be run individually and checks that its predecessor succeeded:

```bash
python -m netlogs.cli ingest   --file data/network_logs_dirty.csv
python -m netlogs.cli validate --file data/network_logs_dirty.csv   # or --batch-id <sha256>
python -m netlogs.cli clean | aggregate | load --file ...           # same options
python -m netlogs.cli test                                          # pytest suite
```

Exit codes: `0` ok, `1` step/command failed, `2` bad arguments or config, `3` stopped by timestamp gate,
`4` another run holds the lock.

Expected result for `network_logs_dirty.csv`: 10,300 raw rows, **9,382 staged, 918 rejected**
(duplicate 287, invalid timestamp 190, invalid port 125, out of range 100, invalid IP 85, missing IP 81,
negative bytes 50), 35 imputed `bytes` values (median 5,187,972), 9,382 mart rows across 366 dates.

## Re-running a batch

A batch is identified by the SHA-256 of the file's bytes. Every step is atomic and idempotent, so failed steps
roll back cleanly and re-runs leave identical output.

| goal | command | effect |
|---|---|---|
| repeat full run | `run --file F` | re-runs all steps with identical results (`ingest` is a no-op for known bytes) |
| retry after failure | `run --file F --from-step aggregate` | resumes from that step without redoing earlier steps |
| rebuild after rule change | `run --file F --from-step clean` | rebuilds staging, quarantine, and mart (including dates that lost all rows) |
| load late events | `run --file NEW` | ingests as a new batch; recomputes only the dates it touches |

### Idempotency per layer

| layer | table | unique key | strategy |
|---|---|---|---|
| raw | `raw_network_logs`, `etl_batches` | `batch_id`, plus `source_record_id` | `INSERT ... ON CONFLICT DO NOTHING` on batch; `COPY` only when new |
| staging | `stg_network_logs` | `batch_id` + `event_ts`, `src_ip`, `dst_ip`, `port` | delete batch rows and rebuild from raw in one transaction |
| quarantine | `rejected_network_logs` | `batch_id` + `source_record_id` | delete and rebuild in the same `clean` transaction |
| mart | `mart_daily_network_stats` | `event_date` + `src_ip` | delete affected dates and insert recomputed rows in one transaction (removes groups that disappeared) |

## Tests

```bash
export TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs
python -m netlogs.cli test          # forwards extra args to pytest, e.g. test -x -k recovery
```

Without `TEST_DATABASE_URL`, database tests are skipped. Each DB test creates and drops its own isolated schema.

| file | covers |
|---|---|
| `test_pipeline.py` | the four required checks (no duplicate mart keys, no bad timestamps, no negative bytes, idempotent re-runs), plus validation counts, cleaning/quarantine, daily aggregation, and report |
| `test_recovery.py` | 5% gate, failure injection and retry across steps, rollback on failed re-run, bad input and reordered columns, advisory lock, late batch, rule change, batch retraction |
| `test_analytics.py` | Q1, Q2, and Q3 (tie-breaking, C collation, rank gaps, calendar spine) |
| `test_parsing.py` | strict SQL parsers (`parse_ts_strict`, `parse_int_strict`, `is_ipv4`) and `bytes` boundary edge cases |
| `test_golden_real_csv.py` | exact numbers on `network_logs_dirty.csv` (skipped when the file is absent) |

## Performance

A 100x synthetic benchmark (`python scripts/benchmark.py --replay --out reports/benchmark.md`, 1.03M rows on
PostgreSQL 14 in Docker) ran end to end in **234.6 s (4,390 rows/s)** with all verification and replay checks
passing. A late batch of 2,000 rows on 3 dates completed in **1.7 s**, scanning 1 of 12 staging partitions.
Full per-step timings, storage sizes, and `EXPLAIN ANALYZE` are in [reports/benchmark.md](reports/benchmark.md)
and analyzed in [DESIGN.md](DESIGN.md).

## Layout

```
sql/          schema.sql  cleaning.sql  aggregation.sql  analytics.sql
src/netlogs/  cli.py  db.py  ingest.py  validate.py  clean.py  aggregate.py  report.py
tests/        pytest suite (isolated schema per test)
scripts/      gen_synthetic.py  benchmark.py
docs/         RUNBOOK.md
reports/      dq_report.md  benchmark.md   (counts and timings only)
```

## Assumptions and decisions

1. **Batches are disjoint increments.** Re-ingesting identical bytes is a no-op under any filename, but a
   different file containing previously loaded events would count them twice. Mistaken batches can be
   retracted (see `docs/RUNBOOK.md`).
2. **Raw preserves input as text.** Empty CSV cells are stored as `''`. Columns are mapped by header name so
   reordered columns load safely; wrong headers or ragged rows fail the whole batch, while blank lines are
   skipped and counted.
3. **Single parsing view (`v_raw_parsed`) with non-throwing SQL parsers.** Both `validate` and `clean` read the
   same view so metrics and quarantine cannot drift. Parsing uses regex guards and nested `CASE` (since SQL
   `AND` does not guarantee short-circuiting), `NUMERIC` range checks before narrowing, and strict IPv4 octet
   regexes rather than `::inet` (which accepts shorthand like `192.168.1`).
4. **Timestamp contract and exclusive rejection precedence.** Valid timestamps are strict `YYYY-MM-DD HH:MM:SS`
   in `[2024-01-01, 2025-01-01)` stored as `timestamp without time zone` (UTC by contract). Each rejected row
   receives one reason in priority order: timestamp (`INVALID_TIMESTAMP` / `TIMESTAMP_OUT_OF_RANGE`),
   `MISSING_REQUIRED_FIELD`, `INVALID_IP`, `INVALID_PORT`, `NEGATIVE_BYTES`.
5. **Deduplication runs after row validation** so an invalid row cannot knock out a valid twin (e.g., rows
   6107 and 8879 in the provided file). Among duplicates, a copy with a non-empty status wins, then the lowest
   `source_record_id`, preserving real `TIMEOUT`/`RESET` events.
6. **Bytes imputation uses the staged batch median.** Empty, non-integer, or larger-than-`BIGINT` values are
   imputed with `percentile_disc(0.5)` over valid staged rows with usable bytes (keeping an exact integer).
   The median across all raw non-negative values is also logged for transparency. Negative values are
   quarantined (`NEGATIVE_BYTES`).
7. **Status and error events.** Status is trimmed and upper-cased; empty becomes `UNKNOWN`. Error events are
   strictly `TIMEOUT` and `RESET` (`ERROR`, `REFUSED`, `UNREACHABLE`, and `UNKNOWN` are excluded).
8. **Quality gate and clean ratio.** The gate stops the pipeline (exit `3`) when empty + invalid + out-of-range
   timestamps strictly exceed 5% of raw rows; `validate` commits its metrics before stopping. A clean ratio
   below `0.5` logs a warning and continues.
9. **Recompute-and-swap mart and deterministic analytics.** Affected dates are recomputed from all staging
   batches and swapped atomically; `src_ip` ties in Q1/Q2 use `COLLATE "C"` for locale-independent results.
10. **PostgreSQL over SQLite + SQL runner notes.** PostgreSQL provides native monthly partitioning,
    `percentile_disc`, `FILTER`, range windows, advisory locks, and transactional DDL. Two lightweight
    implementation caveats: SQL files are split on `;` (so SQL comments must not contain semicolons), and
    `mart_batch_work` retains per-batch hand-off rows as an audit trail (safe to truncate).

## Notes on the provided dataset

- "Missing timestamp (~190)" and "invalid timestamp (~190)" in the spec refer to the same 190 rows (62 empty +
  128 unparseable); "missing IP (~166)" and "invalid IP (~166)" are one combined group (81 + 85); "missing
  bytes (~454)" is the total empty cells across six columns, while `bytes` itself has 35 empty cells.
- Duplicates by raw composite key are 288 rows, vs. 287 among otherwise-valid rows (one duplicate pair has a
  negative-bytes twin).
- `2024-13-45 25:70:70` (30 rows) appears in the CSV though not listed in the spec examples; `port` contains
  non-integer `'abc'`.
- `anomaly_type` has weak alignment with `label` (386 benign rows have an anomaly type; 479 of 495 malicious
  rows have none), so both columns stay in raw only.

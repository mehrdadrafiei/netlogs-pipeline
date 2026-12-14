# Network logs pipeline

A batch pipeline for network logs: **CSV → raw → staging + quarantine → daily mart**, written as a small
Python CLI around plain SQL files, on PostgreSQL 14+. It validates strictly, quarantines every rejected row
with a reason code, and is idempotent at every layer, so any step or the whole run can be repeated safely.

```
network_logs_dirty.csv
        │ ingest        raw_network_logs        every cell stored as text, exactly as read
        │ validate      etl_dq_metrics          data-quality counts and the 5 percent timestamp gate
        │ clean         stg_network_logs        valid, deduplicated, bytes imputed, status normalised
        │               rejected_network_logs  the rest, with a reason code and the original row as JSON
        │ aggregate     mart_batch_work         recompute every date the batch touches, from all staging
        ▼ load          mart_daily_network_stats  swap those dates in, in one transaction
```

Design answers (scale, streaming, late data) are in [DESIGN.md](DESIGN.md). Failure recovery, backfill,
alert thresholds, schema evolution and PII are in [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Prerequisites

- Python 3.10 or newer
- PostgreSQL 14 or newer (tested on 14.25). Docker is optional, it is only a convenient way to get Postgres.
- The input file `network_logs_dirty.csv` in `data/` (it is git-ignored and never committed)

## Setup

```bash
# 1. PostgreSQL 14 (skip if you have one)
docker run --name netlogs-pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=netlogs -p 5432:5432 -d postgres:14
until docker exec netlogs-pg pg_isready -h 127.0.0.1 -U postgres -d netlogs; do sleep 1; done

# 2. Python dependencies (psycopg 3 and pytest)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 3. Configuration (environment variables only, there is no .env loader)
export PYTHONPATH=src
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs   # placeholder credentials
export NETLOGS_SCHEMA=netlogs_dev      # optional: keep all objects in their own schema
mkdir -p data && cp /path/to/network_logs_dirty.csv data/
```

| variable | default | meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection URL |
| `NETLOGS_SCHEMA` | none | put every object in this schema (created by `init-db`) |
| `NETLOGS_TS_GATE` | `0.05` | stop when more than this share of rows has a bad timestamp |
| `NETLOGS_MIN_CLEAN_RATIO` | `0.5` | warn (never stop) when staged / raw is below this |
| `NETLOGS_SLOW_STEP_SECONDS` | `300` | warn when a step takes longer |
| `NETLOGS_FAIL_AT` | unset | test hook, fail on purpose at `<step>:<point>`, see the runbook |

## Run

```bash
python -m netlogs.cli init-db                                   # tables, functions, view, 2024 partitions
python -m netlogs.cli run --file data/network_logs_dirty.csv    # ingest, validate, clean, aggregate, load
python -m netlogs.cli report --file data/network_logs_dirty.csv --out reports/dq_report.md
PGOPTIONS="-c search_path=$NETLOGS_SCHEMA" psql "$DATABASE_URL" -f sql/analytics.sql   # Q1, Q2, Q3
```

`run` prints the batch id on stdout and JSON log lines (counts and ids, never row values) on stderr.
Each step can also be run on its own, and each one refuses to run unless the step before it succeeded:

```bash
python -m netlogs.cli ingest   --file data/network_logs_dirty.csv
python -m netlogs.cli validate --file data/network_logs_dirty.csv     # or --batch-id <sha256>
python -m netlogs.cli clean | aggregate | load  --file ...           # same options
python -m netlogs.cli test                                            # the pytest suite
```

Exit codes: `0` ok, `1` a step or command failed, `2` bad arguments or configuration, `3` stopped by the
timestamp gate, `4` another run holds the lock.

Expected result for the provided file: 10,300 raw rows, **9,382 staged, 918 rejected**
(duplicate 287, invalid timestamp 190, invalid port 125, out of range 100, invalid IP 85, missing IP 81,
negative bytes 50), 35 imputed `bytes` values (median 5,187,972), 9,382 mart rows over 366 dates.

## Re-running a batch

A batch is one file, identified by the SHA-256 of its bytes. Every step is idempotent, so running again is always safe.

| I want to | run | effect |
|---|---|---|
| repeat everything | `run --file F` | every step again with identical results (ingest is a no-op for a known file) |
| retry after a failure | `run --file F --from-step aggregate` | that step and every later one, the earlier work is not redone |
| rebuild after a rule change | `run --file F --from-step clean` | staging, quarantine and the mart are rebuilt, dates that lost all rows are refreshed |
| run one step | `clean --file F` (or `validate`, `aggregate`, `load`) | each step checks that the one before it succeeded |
| add late or corrected events | `run --file NEW` | a new batch, only the dates it touches are recomputed |

A failed step rolled back completely, so there is nothing to clean up first. Raw is never touched by a re-run,
and re-ingesting known bytes is a no-op, also under another file name. Details are in the runbook.

### Idempotency approach per layer

| layer | table | unique key | technique |
|---|---|---|---|
| raw | `raw_network_logs`, `etl_batches` | `batch_id` (file hash), plus row number | `INSERT ... ON CONFLICT DO NOTHING` on the batch, COPY only when it is new |
| staging | `stg_network_logs` | `batch_id` + timestamp, src_ip, dst_ip, port | delete the batch's rows and rebuild them from raw in one transaction |
| quarantine | `rejected_network_logs` | `batch_id` + `source_record_id` | same delete and rebuild, same transaction |
| mart | `mart_daily_network_stats` | `event_date` + `src_ip` | delete the affected dates and insert the recomputed rows in one transaction (not an upsert, so groups that no longer exist disappear) |

## Tests

```bash
export TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs
python -m netlogs.cli test            # or: pytest -q. Extra arguments go to pytest, e.g. test -x -k recovery
```

Without `TEST_DATABASE_URL` the database tests are skipped. Each one creates and drops its own schema, so nothing
touches your data. The suite is 26 tests (48 cases), one file per topic:

| file | covers |
|---|---|
| `test_pipeline.py` | the four required tests (no duplicate mart keys, no bad timestamps, no negative bytes, idempotent re-runs in every layer), then validation counts, cleaning and quarantine, daily aggregation, the report |
| `test_recovery.py` | the 5 percent gate, failure injection in every step with retry, a failed re-run keeping the old output, bad input and reordered columns, the lock, a late batch, a rule change, retracting a batch |
| `test_analytics.py` | Q1, Q2 and Q3 on tiny batches |
| `test_parsing.py` | the strict SQL parsers, bytes edge cases, the shape of the SQL files |
| `test_golden_real_csv.py` | the real file's numbers, skipped when `data/network_logs_dirty.csv` is absent |

## Performance

`python scripts/benchmark.py --replay --out reports/benchmark.md` generates 1.03M synthetic rows (100 times
the input, same defect mix, Zipf-skewed `src_ip`), runs the pipeline, and checks the database against the
generator's expected counts. One run on PostgreSQL 14 in Docker, all checks passing:

| step | seconds | rows/s |
|---|---|---|
| ingest | 14.4 | 71,585 |
| validate | 117.7 | 8,750 |
| clean | 94.6 | 10,891 |
| aggregate | 5.8 | 178,982 |
| load | 2.2 | 465,792 |
| **total** | **234.6** | **4,390** |

A late batch of 2,000 rows on 3 days ran end to end in 1.7 s, scanned 1 of 12 staging partitions and rewrote
2,516 of 260,155 mart rows. Validate and clean are bound by SQL parsing, not by I/O, see DESIGN.md.

## Layout

```
sql/          schema.sql  cleaning.sql  aggregation.sql  analytics.sql
src/netlogs/  cli.py  db.py  ingest.py  validate.py  clean.py  aggregate.py  report.py
tests/        pytest suite, one isolated schema per test
scripts/      gen_synthetic.py  benchmark.py
docs/         RUNBOOK.md
reports/      dq_report.md  benchmark.md   (counts and timings only)
```

## Assumptions and decisions

1. **Batch = file hash, and batches are disjoint increments of events.** Replaying an overlapping or corrected
   file adds its events again. A batch can be retracted, see the runbook.
2. **Raw is text, unchanged.** A CSV has no NULL, so an empty cell is stored as an empty string. Columns are mapped
   by header name. A bad header or a ragged row fails the whole batch, blank lines are skipped and counted.
3. **One view holds every row rule** (`v_raw_parsed`). `validate` and `clean` both read it, so the quality counts
   and the quarantine cannot disagree.
4. **Parsing never raises.** Regex guards with nested `CASE` (SQL does not guarantee that `AND` short-circuits),
   integers parsed as `NUMERIC` and range-checked before narrowing, IPv4 checked by octet regex, not `::inet`
   (which accepts `192.168.1`).
5. **Timestamp contract is `[2024-01-01, 2025-01-01)`**, in UTC, strict `YYYY-MM-DD HH:MM:SS`. Empty or unparseable
   is `INVALID_TIMESTAMP`, valid but outside the range is `TIMESTAMP_OUT_OF_RANGE`. Timestamps are stored as
   `timestamp without time zone`, UTC by contract.
6. **Precedence is exclusive**: timestamp, then missing IP, invalid IP, invalid port, negative bytes. Each row gets one reason.
7. **Deduplication runs after validation**, only among otherwise-valid rows, so an invalid row can never
   knock out a valid twin (source rows 6107 and 8879 are such a pair). Of a duplicate group the copy that has a
   status is kept, then the lowest source row. This keeps real `TIMEOUT` and `RESET` events that an empty copy
   would turn into `UNKNOWN`.
8. **Bytes**: empty, non-integer and larger-than-`BIGINT` values count as missing and get the batch median,
   `percentile_disc(0.5)` over the rows being staged that have usable bytes (an actual observed value, so an
   integer). The median over all raw non-negative values is logged for comparison. Any negative value is `NEGATIVE_BYTES`.
9. **Status** is trimmed and upper-cased, empty becomes `UNKNOWN`. **Error events are exactly `TIMEOUT` and
   `RESET`**, as the task defines. `ERROR`, `REFUSED`, `UNREACHABLE` and `UNKNOWN` are not error events.
10. **The gate** counts empty, unparseable and out-of-range timestamps against all raw rows and stops when the
    share is strictly above 5 percent (2.82 percent in the file). `validate` commits its metrics, is logged as
    failed, and the run exits with 3. A clean ratio below 0.5 only warns.
11. **The mart is never incremented.** Every date a batch touches is recomputed from all staging batches and swapped
    in with delete plus insert in one transaction, which also removes groups that no longer exist after a
    re-clean. `src_ip` ties in Q1 and Q2 are broken with the `C` collation, so results do not depend on the
    database locale.
12. **Each step is one transaction**, followed by one row in `etl_step_runs`. A killed process leaves no row and
    no partial data. One advisory lock per command allows a single writer.
13. **PostgreSQL, not SQLite**: partitioning, window functions over ranges, `FILTER`, `percentile_disc`, advisory
    locks and real transactional DDL are used. SQLite would need workarounds for all of them.
14. **PII**: IP addresses can be personal data depending on context. Logs never contain row values, raw and
    quarantine are the only places holding original rows, see the runbook for retention and pseudonymisation.

## Notes on the data versus the task description

- "Missing timestamp (~190)" and "invalid timestamp (~190)" are one population (62 empty + 128 unparseable).
  "Missing IP (~166)" and "invalid IP (~166)" are one combined total (81 + 85). "Missing bytes (~454)" is the sum of
  empty cells across six columns, the `bytes` column has 35.
- Duplicates by raw key are 288 rows, 287 among otherwise-valid rows (the difference is the negative-bytes pair above).
- `2024-13-45 25:70:70` (30 rows) is in the data but not in the task description. `port` is typed integer
  but holds `abc`.
- `anomaly_type` is barely related to `label` (386 benign rows have one, 479 of 495 malicious rows have none), so
  it is kept in raw only and no analytics rely on it.

## Known limitations

- Running `load` alone long after `aggregate`, after another batch touched the same dates, publishes stale numbers.
  Run `aggregate` first, or use `run`. The runbook lists the production fixes.
- `schema.sql` is `IF NOT EXISTS`, so changed table definitions are not applied to existing tables. There is no
  migration tool, see the runbook. During development drop the schema and run `init-db` again.
- The SQL runner splits files on semicolons, so SQL comments must not contain any. A test guards the statement counts.
- `mart_batch_work` keeps a mart-sized copy per batch (118 MB at 1M rows). It is an audit trail and can be truncated.
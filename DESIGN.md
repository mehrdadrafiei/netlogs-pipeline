# Design notes

Numbers come from `reports/benchmark.md`: 1.03M synthetic rows, PostgreSQL 14 in Docker, one run.

## 1. Scaling to billions of records

PostgreSQL fits this size and not 1B events a day. Measured end to end: **4,390 rows/s** (validate 8.8k, clean 10.9k,
aggregate 179k), so 1B rows take about **63 hours**, and the layers need about **1.3 KB per input row**, around
1.3 TB per 1B rows. A day of 1B events is 11.6k rows/s on average, with peaks and replays far above. Changes:

- **Columnar store or lakehouse** (ClickHouse, Parquet). Land immutable Parquet per hour as raw, validate and
  deduplicate in a vectorised engine. Parsing dominates here and a columnar engine is built for it.
- **Partitioning** by hour or day, sub-partitioned by hash of `src_ip`, ordered by `(event_ts, src_ip)`. Work runs per
  partition in parallel and a retry redoes one partition.
- **Pre-aggregation**: hourly rollups from events, the daily mart from rollups, each replaced per partition. That is
  today's affected-date swap, one level lower.
- **Deduplication** by key hash inside a bounded late-data window, not across all history.

Reason codes, idempotency keys and recompute-and-replace by partition carry over unchanged.

## 2. Streaming data

Kafka (keyed by `src_ip`) feeds micro-batches into the same raw and staging contracts. The batch id becomes the
topic, partition and offset range, so replaying a range is a no-op like re-ingesting a file. Deduplication stays on the
composite key in an idempotent sink. Event-time windows with a watermark and an allowed lateness emit and upsert
mart rows, so the mart becomes an upsert table instead of delete plus insert. Rejected records go to a dead-letter
topic with their reason code.

## 3. Late-arriving data

A late batch is just another batch. `aggregate` recomputes each date it touches from all of staging and `load` swaps
those dates in one transaction, so the result equals a full recompute whatever the arrival order. Measured: 2,000 rows
on 3 old days took **1.7 s**, executed **1 of 12** staging partitions and rewrote 2,516 of 260,155 mart rows.
Corrections are a new or a retracted batch, a full replay is `run --force` (runbook). Limits: batches are disjoint
increments, so an overlapping file counts events twice, and events outside 2024 are quarantined until the contract and
partitions are extended. At scale only partitions inside the lateness window are recomputed, older ones go through
an explicit backfill.

## Trade-offs I would defend

- **Recompute and swap, not increment or upsert.** It heals after late data, re-cleans and rule changes, and removes
  groups that disappeared. It costs reading the affected dates, which rollups remove at scale.
- **One strict parsing view** for validation and quarantine, so counts cannot drift from decisions. The cost is
  parse-bound validate and clean, since each parser runs several times per row. I would try evaluating each once
  (`LATERAL` with `OFFSET 0`). `AS MATERIALIZED` would be wrong: it blocks the `batch_id` pushdown that keeps a
  2,000-row batch at 0.6 s instead of scanning the table.
- **One transaction per step, ledger row after it.** A failed step leaves nothing behind, a retry is always safe.
- **Single writer by advisory lock.** Hazard: `load` run alone long after `aggregate` can publish stale numbers.
  Production: a lock per date or partition, or a staging watermark re-check inside `load`.
- **Operations, schema evolution, PII, alert thresholds:** `docs/RUNBOOK.md`.

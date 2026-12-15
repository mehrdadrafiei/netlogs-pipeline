# Design notes

Numbers come from `reports/benchmark.md`: 1.03M synthetic rows, PostgreSQL 14 in Docker, one run.

## 1. Scaling to billions of records

PostgreSQL fits this size, not 1B events a day. Measured end to end: **about 4,400 rows/s** (validate and clean 9-11k, aggregate about
180k), so 1B rows take about **63 hours**, and the layers need about **1.3 KB per input row** (1.3 TB per 1B).
A day of 1B events is 11.6k rows/s on average, with peaks and replays far above. Changes:

- **Columnar store or lakehouse** (ClickHouse, Parquet): land immutable hourly Parquet as raw, validate and deduplicate
  in a vectorised engine. Parsing dominates here and a columnar engine is built for it.
- **Partitioning** by hour or day, sub-partitioned by hash of `src_ip`, ordered by `(event_ts, src_ip)`. Work runs per
  partition in parallel and a retry redoes one partition.
- **Pre-aggregation**: hourly rollups from events, the daily mart from rollups, each replaced per partition. This is
  today's affected-date swap, one level lower.
- **Deduplication** by key hash inside a bounded late-data window, not across all history.

Reason codes, idempotency keys and recompute-and-replace by partition carry over unchanged.

## 2. Streaming data

Kafka (keyed by `src_ip`) feeds micro-batches into the same raw and staging contracts. The batch id becomes the topic,
partition and offset range, so replaying a range is a no-op like re-ingesting a file. Event-time windows with a watermark
and allowed lateness upsert mart rows, so the mart becomes an upsert table instead of delete plus insert. Rejected
records go to a dead-letter topic with their reason code.

## 3. Late-arriving data

A late batch is just another batch. `aggregate` recomputes each date it touches from all of staging and `load` swaps
those dates in one transaction, so the result equals a full recompute whatever the arrival order. Measured: 2,000 rows
on 3 old days took about **2 s**, scanned **1 of 12** staging partitions and rewrote 2,516 of 260,155 mart rows.
Limits: batches are disjoint increments (an overlapping file counts events twice, fix by retracting the old batch),
and events outside 2024 are quarantined until the contract and partitions are extended. At scale only partitions inside
the lateness window are recomputed, older ones go through an explicit backfill.

## Trade-offs I would defend

- **Recompute and swap, not increment or upsert.** Heals after late data, re-cleans and rule changes, and removes groups
  that disappeared. Cost: reading the affected dates, which rollups remove at scale.
- **One strict parsing view** for validation and quarantine, so counts cannot drift from decisions. Cost: parse-bound
  validate and clean, since each parser runs several times per row. Next step: evaluate each once (`LATERAL ... OFFSET 0`).
  `MATERIALIZED` would be wrong, it blocks the `batch_id` pushdown that keeps a 2,000-row batch at 0.6 s.
- **One transaction per step, ledger row after it.** A failed step leaves nothing behind, so a retry is always safe
  (`run --retries N` automates it).
- **Single writer by advisory lock, plus a staleness guard in `load`**: it compares the event count of the hand-off rows
  with staging and refuses to swap when another batch changed those dates. Production: a lock per date or partition.
- **Operations, schema evolution, PII, alert thresholds:** `docs/RUNBOOK.md`.

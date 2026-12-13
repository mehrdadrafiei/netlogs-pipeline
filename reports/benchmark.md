# Benchmark

- run: 2026-12-13 16:54 UTC, PostgreSQL 14.25 (Debian 14.25-1.pgdg13+1), Python 3.12.3 on Linux
- data: 1,030,000 synthetic rows, seed 42, 77 MB CSV, Zipf-skewed src_ip, 939,502 staged, 90,498 rejected, 259,831 mart rows (259,831 groups)
- ANALYZE between clean and aggregate: no (as the pipeline runs)

## Steps on the full batch

| step | seconds | rows/s |
|---|---|---|
| ingest | 14.39 | 71,585 |
| validate | 117.72 | 8,750 |
| clean | 94.57 | 10,891 |
| aggregate | 5.75 | 178,982 |
| load | 2.21 | 465,792 |
| **total** | **234.64** | **4,390** |

Replay (validate, clean, aggregate, load again on the same batch):

| step | seconds |
|---|---|
| validate | 95.35 |
| clean | 109.08 |
| aggregate | 9.55 |
| load | 3.82 |

## Late-arriving batch

2,000 rows on 2024-09-10, 2024-09-11, 2024-09-12, 3 affected dates.

| step | seconds |
|---|---|
| ingest | 0.046 |
| validate | 0.596 |
| clean | 0.464 |
| aggregate | 0.441 |
| load | 0.134 |

- mart rows rewritten: 2,516 of 260,155 (259,831 before the batch)
- staging partitions in the plan: 12, executed: 1 ['stg_network_logs_202409']
- Execution Time: 432.963 ms

```
Insert on mart_batch_work  (cost=66620149.62..73906934.81 rows=0 width=0) (actual time=428.890..428.899 rows=0 loops=1)
  Buffers: shared hit=15867 read=172 dirtied=100 written=93, local hit=1
  ->  Subquery Scan on "*SELECT*"  (cost=66620149.62..73906934.81 rows=40000 width=79) (actual time=394.086..397.257 rows=2516 loops=1)
        Buffers: shared hit=3388 read=166, local hit=1
        ->  HashAggregate  (cost=66620149.62..73906534.81 rows=40000 width=79) (actual time=394.080..396.898 rows=2516 loops=1)
              Group Key: a.event_date, s.src_ip
              Planned Partitions: 4  Batches: 1  Memory Usage: 1169kB
              Buffers: shared hit=3388 read=166, local hit=1
              ->  Nested Loop  (cost=0.42..18826710.75 rows=532888517 width=31) (actual time=382.753..389.765 rows=9724 loops=1)
                    Buffers: shared hit=3388 read=166, local hit=1
                    ->  Seq Scan on affected_dates a  (cost=0.00..35.50 rows=2550 width=4) (actual time=0.010..0.016 rows=3 loops=1)
                          Buffers: local hit=1
                    ->  Append  (cost=0.42..5293.26 rows=208975 width=35) (actual time=127.592..129.548 rows=3241 loops=3)
                          Buffers: shared hit=3388 read=166
                          ->  Index Only Scan using stg_network_logs_202401_event_ts_src_ip_bytes_status_idx on stg_network_logs_202401 s_1  (cost=0.42..356.74 rows=17548 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202402_event_ts_src_ip_bytes_status_idx on stg_network_logs_202402 s_2  (cost=0.42..337.31 rows=16591 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202403_event_ts_src_ip_bytes_status_idx on stg_network_logs_202403 s_3  (cost=0.42..360.55 rows=17736 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202404_event_ts_src_ip_bytes_status_idx on stg_network_logs_202404 s_4  (cost=0.42..349.85 rows=17208 width=35) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202405_event_ts_src_ip_bytes_status_idx on stg_network_logs_202405 s_5  (cost=0.42..358.31 rows=17625 width=35) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202406_event_ts_src_ip_bytes_status_idx on stg_network_logs_202406 s_6  (cost=0.42..348.01 rows=17118 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202407_event_ts_src_ip_bytes_status_idx on stg_network_logs_202407 s_7  (cost=0.42..359.87 rows=17702 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202408_event_ts_src_ip_bytes_status_idx on stg_network_logs_202408 s_8  (cost=0.42..358.75 rows=17647 width=34) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202409_event_ts_src_ip_bytes_status_idx on stg_network_logs_202409 s_9  (cost=0.42..350.97 rows=17264 width=35) (actual time=0.031..1.684 rows=3241 loops=3)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 9724
                                Buffers: shared hit=3388 read=166
                          ->  Index Only Scan using stg_network_logs_202410_event_ts_src_ip_bytes_status_idx on stg_network_logs_202410 s_10  (cost=0.42..360.02 rows=17710 width=35) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202411_event_ts_src_ip_bytes_status_idx on stg_network_logs_202411 s_11  (cost=0.42..348.22 rows=17128 width=35) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
                          ->  Index Only Scan using stg_network_logs_202412_event_ts_src_ip_bytes_status_idx on stg_network_logs_202412 s_12  (cost=0.42..359.79 rows=17698 width=35) (never executed)
                                Index Cond: ((event_ts >= a.event_date) AND (event_ts < (a.event_date + 1)))
                                Heap Fetches: 0
Planning:
  Buffers: shared hit=4
Planning Time: 0.629 ms
JIT:
  Functions: 57
  Options: Inlining true, Optimization true, Expressions true, Deforming true
  Timing: Generation 3.681 ms, Inlining 20.846 ms, Optimization 165.490 ms, Emission 196.322 ms, Total 386.339 ms
Execution Time: 432.963 ms
```

## Size on disk

| table | MB | bytes/row |
|---|---|---|
| raw_network_logs | 274.1 | 279 |
| rejected_network_logs | 74.1 | 75 |
| mart_batch_work | 117.6 | 120 |
| stg_network_logs | 731.9 | 745 |
| mart_daily_network_stats | 62.4 | 64 |
| **total** | **1,260.2** | **1,283** |

## Capacity at this rate (single node, linear extrapolation)

- end to end: 4,390 rows/s, so 1 billion rows take about 63.3 hours (2.6 days) of continuous processing
- storage: about 1,283 bytes per input row across all layers, so 1 billion rows is about 1.28 TB
- late batch of 2,000 rows end to end: 1.68s

## Checks

| check | result | detail |
|---|---|---|
| raw rows equal the file | PASS | 1,030,000 of 1,030,000 |
| staged rows match | PASS | 939,502 vs expected 939,502 |
| rejects by reason match | PASS |  |
| raw = staged + rejected | PASS |  |
| imputed rows match | PASS | 3,418 |
| mart rows = distinct (date, src_ip) in staging | PASS | 259,831 |
| mart events = staged rows | PASS | 939,502 |
| mart equals a fresh GROUP BY over staging | PASS | {'missing': 0, 'extra': 0} |
| replay leaves staging, quarantine and mart unchanged | PASS |  |
| late batch: only its own dates are recomputed | PASS | ['2024-09-10', '2024-09-11', '2024-09-12'] |
| late batch: mart still equals a fresh GROUP BY | PASS | {'missing': 0, 'extra': 0} |
| late batch: one partition scanned | PASS | scanned ['stg_network_logs_202409'] of 12 listed |


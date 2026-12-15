# Data-quality report, batch c9d80a0be9cb

- batch_id: `c9d80a0be9cb4006a5cae9f05986b6f33a13ee97c64a4111feea881a0830b4db`
- source file: network_logs_dirty.csv (855,087 bytes)
- raw rows: 10,300
- generated: 2026-12-15T06:16:29+00:00

## Alerts

- none

## Steps (latest run of each)

| step | status | seconds | rows in | rows out | rows rejected | attempts |
|---|---|---|---|---|---|---|
| ingest | SUCCEEDED | 0.16 | 10300 | 10300 | 0 | 1 |
| validate | SUCCEEDED | 2.82 | 10300 | 10300 | 631 | 1 |
| clean | SUCCEEDED | 2.23 | 10300 | 9382 | 918 | 1 |
| aggregate | SUCCEEDED | 0.16 | 9382 | 9382 |  | 1 |
| load | SUCCEEDED | 0.08 | 9382 | 9382 |  | 1 |

## Quarantine by reason

| reason | rows |
|---|---|
| DUPLICATE_RECORD | 287 |
| INVALID_TIMESTAMP | 190 |
| INVALID_PORT | 125 |
| TIMESTAMP_OUT_OF_RANGE | 100 |
| INVALID_IP | 85 |
| MISSING_REQUIRED_FIELD | 81 |
| NEGATIVE_BYTES | 50 |

## Data-quality metrics

| metric | value | threshold | severity |
|---|---|---|---|
| bad_timestamp_rate | 0.028155 | 0.05 | OK |
| bytes_imputed | 35 |  | OK |
| bytes_median_raw | 5175860 |  | OK |
| bytes_median_staged | 5187972 |  | OK |
| bytes_unparseable | 0 |  | OK |
| clean_ratio | 0.910874 | 0.5 | OK |
| duplicate_rate | 0.027864 | 0.1 | OK |
| duplicates_among_valid | 287 |  | OK |
| duplicates_raw_key | 288 |  | OK |
| invalid_ip | 85 |  | OK |
| invalid_ip_rate | 0.016117 | 0.05 | OK |
| invalid_port | 125 |  | OK |
| invalid_port_rate | 0.012136 | 0.05 | OK |
| missing_bytes | 35 |  | OK |
| missing_ip | 81 |  | OK |
| missing_status | 234 |  | OK |
| negative_bytes | 50 |  | OK |
| rows_failing_row_checks | 631 |  | OK |
| status_unknown | 227 |  | OK |
| total_records | 10300 |  | OK |
| ts_empty | 62 |  | OK |
| ts_invalid | 128 |  | OK |
| ts_out_of_range | 100 |  | OK |


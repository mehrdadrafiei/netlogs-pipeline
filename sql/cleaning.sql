-- =============================================================================
-- cleaning.sql : raw_network_logs -> stg_network_logs + rejected_network_logs, one batch
--
-- Parameter: %(batch_id)s
--
-- How to run: all statements in a single transaction, one execute() per statement
-- (psycopg cannot send several parameterised statements in one call). The file has no
-- semicolons except as statement terminators, so splitting on them is safe. The last
-- statement returns one summary row for the step log. The caller must check
-- rows_in = rows_staged + rows_rejected and roll back if not.
--
-- Row-level rules (timestamp, IP, port, bytes) live in the view v_raw_parsed in schema.sql.
-- This file only deduplicates, imputes and writes the results.
-- =============================================================================


-- Idempotent re-runs: wipe this batch's previous output and rebuild it from raw, inside
-- the same transaction. Raw and other batches are never touched, so running the step again
-- gives the same rows (only rejected_at and loaded_at change). Aggregates for the affected
-- dates must be refreshed afterwards by re-running aggregate/load.
DELETE FROM rejected_network_logs WHERE batch_id = %(batch_id)s;
DELETE FROM stg_network_logs      WHERE batch_id = %(batch_id)s;


-- Classify every raw row once, so staging, quarantine and the summary all use the same result.
--
-- Deduplication: runs only on rows that passed every other check, so an invalid row can never
-- cause a valid row to be dropped as its "duplicate". Rows sharing the composite key
-- (event_ts, src_ip, dst_ip, port) are ranked, and rank 1 is kept.
--
-- Tie-break (deterministic): prefer the copy that has a status, then the lowest
-- source_record_id (first in the file). In the sample file the copies of a duplicate differ
-- only in whether status is empty, and keeping the filled-in one avoids turning a real
-- TIMEOUT or RESET into UNKNOWN.
CREATE TEMP TABLE clean_work ON COMMIT DROP AS
WITH parsed AS (
    SELECT * FROM v_raw_parsed WHERE batch_id = %(batch_id)s
),
ranked AS (
    SELECT p.*,
           row_number()  OVER w AS rn,
           first_value(source_record_id) OVER w AS kept_id
    FROM parsed p
    WHERE rejection_reason IS NULL
    WINDOW w AS (PARTITION BY event_ts, src_ip, dst_ip, port
                 ORDER BY (status_norm IS NULL), source_record_id)
)
SELECT source_record_id, event_ts, src_ip, dst_ip, port, bytes_val, protocol, status_norm,
       CASE WHEN rn > 1 THEN 'DUPLICATE_RECORD' END AS rejection_reason,
       CASE WHEN rn > 1 THEN kept_id END            AS kept_source_record_id
FROM ranked
UNION ALL
SELECT source_record_id, event_ts, src_ip, dst_ip, port, bytes_val, protocol, status_norm,
       rejection_reason,
       NULL::integer
FROM parsed
WHERE rejection_reason IS NOT NULL;


-- Quarantine: one row per rejected record with the original raw values as JSON.
-- batch_id and source_record_id are already columns, so they are left out of the JSON.
INSERT INTO rejected_network_logs
       (batch_id, source_record_id, rejection_reason, kept_source_record_id, original_record)
SELECT r.batch_id, w.source_record_id, w.rejection_reason, w.kept_source_record_id,
       to_jsonb(r) - 'batch_id' - 'source_record_id'
FROM clean_work w
JOIN raw_network_logs r
  ON r.batch_id = %(batch_id)s AND r.source_record_id = w.source_record_id
WHERE w.rejection_reason IS NOT NULL;


-- Staging.
--
-- Median imputation: rows with missing bytes (empty, non-integer or larger than BIGINT) get
-- the batch median. The median is taken over the rows being staged (valid and deduplicated)
-- that have a usable bytes value, so quarantined rows never influence it. percentile_disc
-- returns an actual observed value, so the result is an integer and deterministic.
-- If no row in the batch has usable bytes the median is NULL, those rows stay NULL and are
-- not flagged as imputed.
--
-- Status: trimmed and upper-cased in the view, and an empty status becomes 'UNKNOWN'.
-- UNKNOWN is not an error event (only TIMEOUT and RESET are, see aggregation.sql).
WITH med AS (
    SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY bytes_val) AS median_bytes
    FROM clean_work
    WHERE rejection_reason IS NULL
)
INSERT INTO stg_network_logs
       (batch_id, source_record_id, event_ts, src_ip, dst_ip, port,
        bytes, bytes_imputed, protocol, status)
SELECT %(batch_id)s, w.source_record_id, w.event_ts, w.src_ip, w.dst_ip, w.port,
       COALESCE(w.bytes_val, med.median_bytes),
       (w.bytes_val IS NULL AND med.median_bytes IS NOT NULL),
       w.protocol,
       COALESCE(w.status_norm, 'UNKNOWN')
FROM clean_work w
CROSS JOIN med
WHERE w.rejection_reason IS NULL;


-- Summary row for the step log (counts come from the tables just written).
-- median_bytes_raw is the median over every non-negative bytes value in the raw batch,
-- including rows that were quarantined. It is informational, to show the effect of the
-- population choice, and is not used for imputation.
SELECT
    (SELECT count(*) FROM raw_network_logs      WHERE batch_id = %(batch_id)s) AS rows_in,
    (SELECT count(*) FROM stg_network_logs      WHERE batch_id = %(batch_id)s) AS rows_staged,
    (SELECT count(*) FROM rejected_network_logs WHERE batch_id = %(batch_id)s) AS rows_rejected,
    (SELECT count(*) FROM stg_network_logs
      WHERE batch_id = %(batch_id)s AND bytes_imputed)                          AS bytes_imputed,
    (SELECT count(*) FROM stg_network_logs
      WHERE batch_id = %(batch_id)s AND status = 'UNKNOWN')                     AS status_unknown,
    (SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY bytes_val)
       FROM clean_work WHERE rejection_reason IS NULL)                          AS median_bytes_staged,
    (SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY bytes_val)
       FROM v_raw_parsed WHERE batch_id = %(batch_id)s)                         AS median_bytes_raw,
    (SELECT COALESCE(jsonb_object_agg(rejection_reason, n), '{}'::jsonb)
       FROM (SELECT rejection_reason, count(*) AS n
               FROM rejected_network_logs
              WHERE batch_id = %(batch_id)s
              GROUP BY rejection_reason) x)                                     AS rejected_by_reason;

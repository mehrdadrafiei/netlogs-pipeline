-- =============================================================================
-- aggregation.sql : stg_network_logs -> mart_daily_network_stats, for one batch
--
-- Parameter: %(batch_id)s
--
-- Two sections, one per CLI step. The runner splits the file at the "-- step: <name>"
-- marker lines, then splits each section on semicolons (there are none except as statement
-- terminators) and runs the statements in order inside one transaction. The last statement
-- of each section returns one summary row for the step log.
--
-- Approach: a batch is a disjoint increment of events, so the mart is never incremented.
-- Instead every date the batch touches is recomputed from ALL staging batches and swapped in.
-- That makes late-arriving events, re-runs and re-cleans all give the correct answer.
-- =============================================================================


-- step: aggregate

-- Affected dates = dates present in this batch's staging rows, plus the dates recorded by the
-- previous successful aggregate run of this batch. The second part matters after a re-clean
-- with changed rules: a date that lost all of the batch's rows no longer appears in staging,
-- but its mart rows still need refreshing.
CREATE TEMP TABLE affected_dates ON COMMIT DROP AS
SELECT DISTINCT event_date
FROM (
    SELECT event_ts::date AS event_date
    FROM stg_network_logs
    WHERE batch_id = %(batch_id)s
    UNION ALL
    SELECT d::date
    FROM jsonb_array_elements_text(COALESCE(
             (SELECT details -> 'affected_dates'
                FROM etl_step_runs
               WHERE batch_id = %(batch_id)s AND step = 'aggregate' AND status = 'SUCCEEDED'
               ORDER BY run_id DESC
               LIMIT 1),
             '[]'::jsonb)) AS d
) x;


-- Replace this batch's hand-off rows.
DELETE FROM mart_batch_work WHERE batch_id = %(batch_id)s;


-- Recompute each affected date from every batch in staging (not just this one).
-- The join uses a half-open timestamp range per date so the (event_ts, src_ip) index applies.
-- The plan lists every monthly partition, but in EXPLAIN ANALYZE only the partitions that
-- overlap the affected dates are executed and the rest show as "never executed".
-- Casts: SUM(bigint) and AVG(bigint) return numeric, the mart wants bigint and double precision.
-- bytes can be NULL only for a batch with no usable bytes, so SUM is wrapped in COALESCE and
-- AVG simply ignores NULLs. Error events are exactly TIMEOUT and RESET (UNKNOWN is not one).
INSERT INTO mart_batch_work
       (batch_id, event_date, src_ip, total_events, total_bytes, avg_bytes, error_events)
SELECT %(batch_id)s,
       a.event_date,
       s.src_ip,
       count(*),
       COALESCE(sum(s.bytes), 0)::bigint,
       avg(s.bytes)::double precision,
       count(*) FILTER (WHERE s.status IN ('TIMEOUT', 'RESET'))
FROM affected_dates a
JOIN stg_network_logs s
  ON s.event_ts >= a.event_date
 AND s.event_ts <  a.event_date + 1
GROUP BY a.event_date, s.src_ip;


-- Summary row for the step log. rows_in is the number of staged events aggregated (all
-- batches, for the affected dates), rows_out is the number of mart rows prepared.
-- affected_dates is stored in the step log details and read back by the next aggregate and by load.
SELECT
    (SELECT COALESCE(sum(total_events), 0) FROM mart_batch_work WHERE batch_id = %(batch_id)s) AS rows_in,
    (SELECT count(*)                       FROM mart_batch_work WHERE batch_id = %(batch_id)s) AS rows_out,
    (SELECT COALESCE(jsonb_agg(event_date ORDER BY event_date), '[]'::jsonb)
       FROM affected_dates)                                                                    AS affected_dates;


-- step: load

-- The dates to swap are the ones the latest successful aggregate run recorded.
CREATE TEMP TABLE load_dates ON COMMIT DROP AS
SELECT d::date AS event_date
FROM jsonb_array_elements_text(COALESCE(
         (SELECT details -> 'affected_dates'
            FROM etl_step_runs
           WHERE batch_id = %(batch_id)s AND step = 'aggregate' AND status = 'SUCCEEDED'
           ORDER BY run_id DESC
           LIMIT 1),
         '[]'::jsonb)) AS d;


-- Swap: remove the affected dates, then insert the freshly computed rows. This is a delete
-- followed by an insert (not an upsert) so that groups which no longer exist, for example
-- after a re-clean, do not linger as stale rows. Both statements run in the same transaction,
-- so readers never see a half-swapped date. The primary key still guards against duplicates.
DELETE FROM mart_daily_network_stats
WHERE event_date IN (SELECT event_date FROM load_dates);

INSERT INTO mart_daily_network_stats
       (event_date, src_ip, total_events, total_bytes, avg_bytes, error_events)
SELECT event_date, src_ip, total_events, total_bytes, avg_bytes, error_events
FROM mart_batch_work
WHERE batch_id = %(batch_id)s;


-- Summary row for the step log. rows_in is what the work table held and rows_out is what the mart
-- now holds for the affected dates. work_events vs staged_events is the staleness guard: if another
-- batch changed staging for these dates after aggregate ran, the hand-off rows are out of date.
-- The caller checks both pairs and rolls back the swap if either differs.
SELECT
    (SELECT count(*) FROM mart_batch_work WHERE batch_id = %(batch_id)s)                          AS rows_in,
    (SELECT count(*) FROM mart_daily_network_stats
      WHERE event_date IN (SELECT event_date FROM load_dates))                                    AS rows_out,
    (SELECT count(*) FROM load_dates)                                                             AS dates_swapped,
    (SELECT COALESCE(sum(total_events), 0)::bigint FROM mart_batch_work
      WHERE batch_id = %(batch_id)s)                                                              AS work_events,
    (SELECT count(*) FROM load_dates d
       JOIN stg_network_logs s ON s.event_ts >= d.event_date AND s.event_ts < d.event_date + 1)   AS staged_events;

-- =============================================================================
-- schema.sql : Network Logs pipeline  (PostgreSQL 14+; idempotent; no PG15/16-only features)
--
-- Execute with NO bind parameters (psycopg then treats '%' literally) inside one transaction.
-- Nothing here hard-codes a schema name: tests create an isolated schema and set search_path.
-- =============================================================================

CREATE TABLE IF NOT EXISTS schema_version (
    version     integer     PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now(),
    note        text
);

-- -----------------------------------------------------------------------------
-- Helper functions. Set-based SQL cannot catch a failed cast, so every parser
-- below returns NULL for bad input and can never raise.
-- Nested CASE (not AND) is used wherever a cast must not run unless a guard holds,
-- because PostgreSQL does not guarantee left-to-right evaluation of AND/OR.
-- -----------------------------------------------------------------------------

-- Strict timestamp parser: only 'YYYY-MM-DD HH:MM:SS' (UTC) is accepted. Rejects impossible
-- dates (2024-02-30), 2024-13-45 25:70:70, 2024/01/01 12:00:00, 01-01-2024 12:00:00 and
-- fractional seconds.
CREATE OR REPLACE FUNCTION parse_ts_strict(t text) RETURNS timestamp
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE
      WHEN t ~ '^[1-9][0-9]{3}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01]) ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]$'
      THEN CASE
             WHEN substr(t, 9, 2)::int <=
                  extract(day FROM make_date(substr(t, 1, 4)::int, substr(t, 6, 2)::int, 1)
                                   + interval '1 month' - interval '1 day')::int
             THEN t::timestamp
           END
    END
$$;

-- Integer parser that returns NUMERIC, never INT/BIGINT, so range checks happen
-- BEFORE any narrowing cast. Up to 30 digits (a BIGINT needs 19) keeps the cast safe;
-- longer strings are treated as non-numeric. Optional leading '-', no '+', no decimals.
CREATE OR REPLACE FUNCTION parse_int_strict(t text) RETURNS numeric
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN t ~ '^-?[0-9]{1,30}$' THEN t::numeric END
$$;

-- IPv4 check via octet regex (0-255, no leading zeros). Not ::inet, which accepts '192.168.1'
-- and IPv6. The data contract is IPv4 only.
CREATE OR REPLACE FUNCTION is_ipv4(t text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT coalesce(
        t ~ '^((25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])[.]){3}(25[0-5]|2[0-4][0-9]|1[0-9]{2}|[1-9]?[0-9])$',
        false)
$$;

-- Creates one monthly range partition of a partitioned table (idempotent).
CREATE OR REPLACE FUNCTION ensure_month_partition(parent regclass, month_start date)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    nsp text := (SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = parent);
    rel text := (SELECT relname FROM pg_class WHERE oid = parent);
    lo  date := date_trunc('month', month_start::timestamp)::date;
BEGIN
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                   nsp, rel || '_' || to_char(lo, 'YYYYMM'), parent, lo, (lo + interval '1 month')::date);
END
$$;

-- -----------------------------------------------------------------------------
-- Control plane
-- -----------------------------------------------------------------------------

-- One row per input file. batch_id is the sha256 of the file bytes, so re-ingesting the same
-- bytes hits the PK and is a no-op, even under a different filename.
CREATE TABLE IF NOT EXISTS etl_batches (
    batch_id       text        PRIMARY KEY,
    source_file    text        NOT NULL,
    file_bytes     bigint      NOT NULL,
    raw_row_count  integer     NOT NULL,
    ingested_at    timestamptz NOT NULL DEFAULT now()
);

-- Step log: one row per step execution, written in its own transaction after the step's
-- transaction has committed or rolled back (success or failure). There is no RUNNING state or attempt counter (count
-- rows instead) and no FK, since a failed ingest has no etl_batches row. A killed process
-- leaves no row, and because steps are idempotent it is simply re-run.
-- details holds extras such as median_bytes, per-reason counts and affected_dates.
CREATE TABLE IF NOT EXISTS etl_step_runs (
    run_id         bigserial   PRIMARY KEY,
    batch_id       text        NOT NULL,
    step           text        NOT NULL CHECK (step IN ('ingest','validate','clean','aggregate','load')),
    status         text        NOT NULL CHECK (status IN ('SUCCEEDED','FAILED')),
    started_at     timestamptz NOT NULL,
    finished_at    timestamptz NOT NULL DEFAULT now(),
    rows_in        bigint,
    rows_out       bigint,
    rows_rejected  bigint,
    error          text,
    details        jsonb       NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS ix_step_runs_batch_step ON etl_step_runs (batch_id, step, run_id DESC);

-- Data-quality results and thresholds, feeding the DQ report. Re-validating a batch upserts.
CREATE TABLE IF NOT EXISTS etl_dq_metrics (
    batch_id     text        NOT NULL,
    metric       text        NOT NULL,
    value        numeric,
    threshold    numeric,
    severity     text        NOT NULL CHECK (severity IN ('OK','WARN','STOP')),
    computed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, metric)
);

-- -----------------------------------------------------------------------------
-- Raw  (standard table)
-- -----------------------------------------------------------------------------

-- Raw data, stored as read. Every column is TEXT NOT NULL DEFAULT '':
--   * a CSV has no NULL, so an empty cell is stored as ''
--   * NOT NULL turns any accidental NULL from the loader into a hard error
--   * no trimming or case-folding here, that happens in v_raw_parsed
-- The loader must use psycopg COPY in text format with Python str values only (COPY with
-- FORMAT csv would turn unquoted empties into NULL by default).
-- source_record_id is the 1-based data row number, header excluded.
CREATE TABLE IF NOT EXISTS raw_network_logs (
    batch_id          text    NOT NULL REFERENCES etl_batches (batch_id),
    source_record_id  integer NOT NULL,
    "timestamp"       text    NOT NULL DEFAULT '',
    src_ip            text    NOT NULL DEFAULT '',
    dst_ip            text    NOT NULL DEFAULT '',
    port              text    NOT NULL DEFAULT '',
    bytes             text    NOT NULL DEFAULT '',
    protocol          text    NOT NULL DEFAULT '',
    status            text    NOT NULL DEFAULT '',
    label             text    NOT NULL DEFAULT '',
    anomaly_type      text    NOT NULL DEFAULT '',
    PRIMARY KEY (batch_id, source_record_id)
);

-- -----------------------------------------------------------------------------
-- Quarantine  (standard table)
-- -----------------------------------------------------------------------------

-- Rows rejected by cleaning, with one of seven reason codes and the full raw row as JSON.
-- kept_source_record_id is an audit link to the surviving row, set only for DUPLICATE_RECORD.
CREATE TABLE IF NOT EXISTS rejected_network_logs (
    batch_id               text        NOT NULL,
    source_record_id       integer     NOT NULL,
    rejection_reason       text        NOT NULL CHECK (rejection_reason IN
                              ('INVALID_TIMESTAMP','TIMESTAMP_OUT_OF_RANGE','MISSING_REQUIRED_FIELD',
                               'INVALID_IP','INVALID_PORT','NEGATIVE_BYTES','DUPLICATE_RECORD')),
    kept_source_record_id  integer,
    rejected_at            timestamptz NOT NULL DEFAULT now(),
    original_record        jsonb       NOT NULL,
    PRIMARY KEY (batch_id, source_record_id)
);
CREATE INDEX IF NOT EXISTS ix_rejected_reason ON rejected_network_logs (batch_id, rejection_reason);

-- -----------------------------------------------------------------------------
-- Staging  (partitioned by month on event_ts)
-- -----------------------------------------------------------------------------

-- Clean rows, unique per batch_id + composite key. Contains no invalid timestamps, negative
-- bytes or bad IPs/ports, and status is never NULL. label and anomaly_type are deliberately
-- left in raw only.
-- The PK includes the partition key (event_ts), which partitioned tables require.
-- There is no DEFAULT partition: out-of-contract rows are quarantined before they get here,
-- so a missing partition should fail loudly instead of silently absorbing bad data.
-- event_ts is TIMESTAMP without time zone, meaning UTC by contract. This avoids session
-- time zone surprises in partition bounds and date casts.
-- bytes is NULL only when the whole batch had no usable value (median undefined).
CREATE TABLE IF NOT EXISTS stg_network_logs (
    batch_id          text        NOT NULL,
    source_record_id  integer     NOT NULL,            -- lineage back to raw_network_logs
    event_ts          timestamp   NOT NULL,
    src_ip            varchar(45) NOT NULL,
    dst_ip            varchar(45) NOT NULL,
    port              integer     NOT NULL CHECK (port BETWEEN 1 AND 65535),
    bytes             bigint      CHECK (bytes IS NULL OR bytes >= 0),
    bytes_imputed     boolean     NOT NULL DEFAULT false,
    protocol          text,
    status            text        NOT NULL CHECK (status <> ''),
    loaded_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, event_ts, src_ip, dst_ip, port)
) PARTITION BY RANGE (event_ts);

-- Serves the date-range recompute in the aggregate step (partition pruning, index-only scans).
CREATE INDEX IF NOT EXISTS ix_stg_ts_src ON stg_network_logs (event_ts, src_ip) INCLUDE (bytes, status);

-- -----------------------------------------------------------------------------
-- Mart  (partitioned by month on event_date)
-- -----------------------------------------------------------------------------

-- Daily stats per source IP, unique on (event_date, src_ip). aggregate/load recompute whole
-- affected dates from all staging batches and swap them in (DELETE + INSERT in one
-- transaction). computed_at is an extra audit column.
CREATE TABLE IF NOT EXISTS mart_daily_network_stats (
    event_date    date             NOT NULL,
    src_ip        varchar(45)      NOT NULL,
    total_events  bigint           NOT NULL,
    total_bytes   bigint           NOT NULL,
    avg_bytes     double precision,
    error_events  bigint           NOT NULL,
    computed_at   timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (event_date, src_ip)
) PARTITION BY RANGE (event_date);

-- Batch-scoped hand-off between `aggregate` (writes) and `load` (swaps into the mart), same
-- shape as the mart. Rows are kept after load for audit, and re-aggregating a batch replaces them.
-- Assumes a single writer and `aggregate` followed immediately by `load` (what `run` does).
-- Running `load` alone long after `aggregate` can publish stale numbers if another batch touched
-- the same dates in between, so re-run `aggregate` first. Production alternatives are in DESIGN.md.
-- The affected dates (current staging dates plus the previous aggregate run's dates) are kept in
-- etl_step_runs.details->'affected_dates', so dates that lost all rows on a re-clean still refresh.
CREATE TABLE IF NOT EXISTS mart_batch_work (
    batch_id      text             NOT NULL,
    event_date    date             NOT NULL,
    src_ip        varchar(45)      NOT NULL,
    total_events  bigint           NOT NULL,
    total_bytes   bigint           NOT NULL,
    avg_bytes     double precision,
    error_events  bigint           NOT NULL,
    PRIMARY KEY (batch_id, event_date, src_ip)
);

-- -----------------------------------------------------------------------------
-- Single source of truth for parsing and row-level validation. Both validate and clean read
-- this view, so DQ counts and quarantine classification cannot drift apart.
-- Always filter by batch_id (it is the PK prefix, and CTEs are inlined on PG12+).
--
-- *_state values:  ts: empty|invalid|out_of_range|ok     ip: empty|invalid|ok
--                  port: empty|invalid|ok                  bytes: empty|non_numeric|negative|out_of_range|ok
-- rejection_reason takes one value per row, in the spec's precedence order. NULL means the row
-- passes every row-level check. DUPLICATE_RECORD is not assigned here, because deduplication
-- must only look at rows that passed all other checks (see cleaning.sql).
--
-- Notes:
--   * The contract v1 timestamp range [2024-01-01, 2025-01-01) is hard-coded below, which
--     includes 2024-12-31 23:59:59 at one-second resolution. A contract change means editing
--     this view and adding partitions.
--   * bytes that are non-integer text ('5.0', '1e3', 'abc') or larger than BIGINT are treated as
--     missing and imputed, since the spec has no reason code for them. Negative values of any
--     size are NEGATIVE_BYTES.
--   * port and bytes accept digit strings with leading zeros as their numeric value, IP octets don't.
--   * status is trimmed and upper-cased. Empty becomes NULL here, and cleaning.sql sets 'UNKNOWN'.
-- -----------------------------------------------------------------------------
DROP VIEW IF EXISTS v_raw_parsed;
CREATE VIEW v_raw_parsed AS
WITH t AS (
    SELECT batch_id, source_record_id,
           NULLIF(btrim("timestamp"), '') AS ts_txt,
           NULLIF(btrim(src_ip), '')      AS src_txt,
           NULLIF(btrim(dst_ip), '')      AS dst_txt,
           NULLIF(btrim(port), '')        AS port_txt,
           NULLIF(btrim(bytes), '')       AS bytes_txt,
           NULLIF(btrim(protocol), '')    AS protocol_txt,
           NULLIF(btrim(status), '')      AS status_txt
    FROM raw_network_logs
), p AS (
    SELECT t.*,
           parse_ts_strict(ts_txt)    AS event_ts,
           parse_int_strict(port_txt)  AS port_num,
           parse_int_strict(bytes_txt) AS bytes_num
    FROM t
), s AS (
    SELECT p.*,
           CASE WHEN ts_txt IS NULL THEN 'empty'
                WHEN event_ts IS NULL THEN 'invalid'
                WHEN event_ts < TIMESTAMP '2024-01-01 00:00:00'
                  OR event_ts >= TIMESTAMP '2025-01-01 00:00:00' THEN 'out_of_range'
                ELSE 'ok' END AS ts_state,
           CASE WHEN src_txt IS NULL THEN 'empty' WHEN is_ipv4(src_txt) THEN 'ok' ELSE 'invalid' END AS src_state,
           CASE WHEN dst_txt IS NULL THEN 'empty' WHEN is_ipv4(dst_txt) THEN 'ok' ELSE 'invalid' END AS dst_state,
           CASE WHEN port_txt IS NULL THEN 'empty'
                WHEN port_num BETWEEN 1 AND 65535 THEN 'ok'
                ELSE 'invalid' END AS port_state,
           CASE WHEN bytes_txt IS NULL THEN 'empty'
                WHEN bytes_num IS NULL THEN 'non_numeric'
                WHEN bytes_num < 0 THEN 'negative'
                WHEN bytes_num > 9223372036854775807 THEN 'out_of_range'   -- BIGINT max, checked in NUMERIC
                ELSE 'ok' END AS bytes_state
    FROM p
)
SELECT batch_id,
       source_record_id,
       event_ts,
       ts_state,
       src_txt  AS src_ip,
       dst_txt  AS dst_ip,
       src_state,
       dst_state,
       CASE WHEN port_state = 'ok'  THEN port_num::integer END AS port,
       port_state,
       CASE WHEN bytes_state = 'ok' THEN bytes_num::bigint END AS bytes_val,
       bytes_state,
       protocol_txt          AS protocol,
       upper(status_txt)     AS status_norm,
       CASE WHEN ts_state IN ('empty','invalid')       THEN 'INVALID_TIMESTAMP'
            WHEN ts_state = 'out_of_range'             THEN 'TIMESTAMP_OUT_OF_RANGE'
            WHEN src_state = 'empty' OR dst_state = 'empty'     THEN 'MISSING_REQUIRED_FIELD'
            WHEN src_state = 'invalid' OR dst_state = 'invalid' THEN 'INVALID_IP'
            WHEN port_state <> 'ok'                    THEN 'INVALID_PORT'
            WHEN bytes_state = 'negative'              THEN 'NEGATIVE_BYTES'
       END AS rejection_reason
FROM s;

-- -----------------------------------------------------------------------------
-- Privacy annotations (see DESIGN.md, PII / GDPR). IPs can be personal data depending on context.
-- -----------------------------------------------------------------------------
COMMENT ON COLUMN raw_network_logs.src_ip  IS 'IP address: potentially personal data depending on context; restrict access, apply retention.';
COMMENT ON COLUMN raw_network_logs.dst_ip  IS 'IP address: potentially personal data depending on context; restrict access, apply retention.';
COMMENT ON COLUMN rejected_network_logs.original_record IS 'Full raw row incl. IPs: potentially personal data; restrict access, apply retention.';
COMMENT ON COLUMN stg_network_logs.src_ip  IS 'IP address: potentially personal data depending on context.';
COMMENT ON COLUMN mart_daily_network_stats.src_ip IS 'IP address: potentially personal data depending on context; candidate for pseudonymisation in shared marts.';

-- -----------------------------------------------------------------------------
-- Initial partitions for contract v1 (calendar year 2024). Safe to re-run.
-- -----------------------------------------------------------------------------
SELECT ensure_month_partition('stg_network_logs'::regclass, m::date)
FROM generate_series(timestamp '2024-01-01', timestamp '2024-12-01', interval '1 month') AS m;

SELECT ensure_month_partition('mart_daily_network_stats'::regclass, m::date)
FROM generate_series(timestamp '2024-01-01', timestamp '2024-12-01', interval '1 month') AS m;

INSERT INTO schema_version (version, note) VALUES (1, 'initial schema, contract v1 (2024)')
ON CONFLICT (version) DO NOTHING;

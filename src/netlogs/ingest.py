"""ingest: CSV file -> raw_network_logs, one batch per file (batch_id = sha256 of the file bytes)."""
from __future__ import annotations

import csv
import hashlib
from pathlib import Path

import psycopg

from .db import StepError, StepResult, fail_point, log_event, run_step

COLUMNS = ["timestamp", "src_ip", "dst_ip", "port", "bytes", "protocol", "status", "label", "anomaly_type"]

# COPY in text format with Python str values only: an empty CSV cell arrives as '' and is stored as ''.
_COPY = ('COPY raw_network_logs (batch_id, source_record_id, "timestamp", src_ip, dst_ip, port, '
         'bytes, protocol, status, label, anomaly_type) FROM STDIN')


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def ingest(conn: psycopg.Connection, path: str | Path) -> str:
    """Load the file as a new batch and return its batch_id. Re-ingesting the same bytes is a no-op."""
    path = Path(path)
    try:
        batch_id = file_sha256(path)
    except OSError as exc:
        log_event("ERROR", "ingest_file_unreadable", file=path.name, error=type(exc).__name__)
        raise StepError(f"cannot read {path.name}: {exc.strerror}") from exc
    run_step(conn, "ingest", batch_id, lambda c: _load_file(c, path, batch_id))
    return batch_id


def _load_file(conn: psycopg.Connection, path: Path, batch_id: str) -> StepResult:
    inserted = conn.execute(
        """INSERT INTO etl_batches (batch_id, source_file, file_bytes, raw_row_count)
           VALUES (%s, %s, %s, 0) ON CONFLICT (batch_id) DO NOTHING RETURNING batch_id""",
        (batch_id, path.name, path.stat().st_size),
    ).fetchone()
    if inserted is None:
        existing = conn.execute("SELECT raw_row_count FROM etl_batches WHERE batch_id = %s", (batch_id,)).fetchone()
        return StepResult(rows_in=existing["raw_row_count"], rows_out=0, rows_rejected=0,
                          details={"skipped": "batch already ingested", "source_file": path.name})

    count = blank = 0
    # utf-8-sig only strips a BOM if there is one. newline="" lets the csv module handle CRLF.
    with open(path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header is None:
            raise StepError("file is empty (no header row)")
        header = [h.strip() for h in header]
        if sorted(header) != sorted(COLUMNS):
            raise StepError(f"unexpected header {header}, expected columns {COLUMNS}")
        order = [header.index(c) for c in COLUMNS]  # columns are mapped by name, not position

        with conn.cursor() as cur, cur.copy(_COPY) as copy:
            for row in reader:
                if not row:  # blank line, not a record
                    blank += 1
                    continue
                if len(row) != len(COLUMNS):
                    raise StepError(f"record {count + 1} has {len(row)} fields, expected {len(COLUMNS)}")
                count += 1  # source_record_id: 1-based data row, header excluded
                copy.write_row((batch_id, count, *(row[i] for i in order)))

    fail_point("ingest", "after_copy")  # rows are copied, the batch row still says 0
    conn.execute("UPDATE etl_batches SET raw_row_count = %s WHERE batch_id = %s", (count, batch_id))
    return StepResult(rows_in=count, rows_out=count, rows_rejected=0,
                      details={"source_file": path.name, "file_bytes": path.stat().st_size,
                               "blank_lines_skipped": blank})

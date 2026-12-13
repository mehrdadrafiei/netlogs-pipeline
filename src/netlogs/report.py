"""report: Markdown data-quality and step report for one batch. Counts only, no row values."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg

from .db import SLOW_STEP_SECONDS, STEPS, StepError

_LATEST_RUNS = """
SELECT DISTINCT ON (r.step)
       r.step, r.status, r.started_at, r.finished_at, r.rows_in, r.rows_out, r.rows_rejected, r.error,
       (SELECT count(*) FROM etl_step_runs x WHERE x.batch_id = r.batch_id AND x.step = r.step) AS attempts
FROM etl_step_runs r
WHERE r.batch_id = %s
ORDER BY r.step, r.run_id DESC
"""


def _fmt(value) -> str:
    if value is None:
        return ""
    if isinstance(value, (Decimal, float)):
        text = format(value, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    return str(value)


def _table(headers: list[str], rows: list[list]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(_fmt(c) for c in row) + " |" for row in rows]
    return lines + [""]


def build_report(conn: psycopg.Connection, batch_id: str) -> str:
    batch = conn.execute("SELECT * FROM etl_batches WHERE batch_id = %s", (batch_id,)).fetchone()
    if batch is None:
        raise StepError("unknown batch, ingest the file first")
    runs = {r["step"]: r for r in conn.execute(_LATEST_RUNS, (batch_id,)).fetchall()}
    metrics = conn.execute(
        "SELECT metric, value, threshold, severity FROM etl_dq_metrics WHERE batch_id = %s ORDER BY metric",
        (batch_id,)).fetchall()
    rejected = conn.execute(
        """SELECT rejection_reason, count(*) AS n FROM rejected_network_logs
            WHERE batch_id = %s GROUP BY rejection_reason ORDER BY n DESC, rejection_reason""",
        (batch_id,)).fetchall()

    alerts, step_rows = [], []
    for step in STEPS:
        r = runs.get(step)
        if r is None:
            step_rows.append([step, "not run", "", "", "", "", ""])
            continue
        seconds = round((r["finished_at"] - r["started_at"]).total_seconds(), 2)
        step_rows.append([step, r["status"], seconds, r["rows_in"], r["rows_out"], r["rows_rejected"], r["attempts"]])
        if r["status"] == "FAILED":
            alerts.append(f"FAILED step {step}: {r['error']}")
        if seconds > SLOW_STEP_SECONDS:
            alerts.append(f"SLOW step {step}: {seconds}s (threshold {SLOW_STEP_SECONDS}s)")
    for m in metrics:
        if m["severity"] != "OK":
            alerts.append(f"{m['severity']} {m['metric']} = {_fmt(m['value'])} (threshold {_fmt(m['threshold'])})")

    lines = [
        f"# Data-quality report, batch {batch_id[:12]}",
        "",
        f"- batch_id: `{batch_id}`",
        f"- source file: {batch['source_file']} ({batch['file_bytes']:,} bytes)",
        f"- raw rows: {batch['raw_row_count']:,}",
        f"- generated: {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        "## Alerts",
        "",
        *([f"- {a}" for a in alerts] or ["- none"]),
        "",
        "## Steps (latest run of each)",
        "",
        *_table(["step", "status", "seconds", "rows in", "rows out", "rows rejected", "attempts"], step_rows),
        "## Quarantine by reason",
        "",
        *_table(["reason", "rows"], [[r["rejection_reason"], r["n"]] for r in rejected]),
        "## Data-quality metrics",
        "",
        *_table(["metric", "value", "threshold", "severity"],
                [[m["metric"], m["value"], m["threshold"], m["severity"]] for m in metrics]),
    ]
    return "\n".join(lines)


def report(conn: psycopg.Connection, batch_id: str, out: str | None = None) -> None:
    text = build_report(conn, batch_id)
    if out:
        path = Path(out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text + "\n", encoding="utf-8")
    else:
        print(text)

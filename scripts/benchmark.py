#!/usr/bin/env python3
"""Benchmark the pipeline on synthetic data and check the result against the generator's expected counts.

    export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/netlogs
    python scripts/benchmark.py                       # about 1.03M rows
    python scripts/benchmark.py --rows 200000 --replay --out reports/benchmark.md

It uses its own schema, dropped and recreated on every run. The name must contain "bench", and
NETLOGS_SCHEMA from the shell is ignored, so a dev schema can never be dropped by accident.
The report holds timings, counts and sizes only, no row values.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).resolve().parent)]

import psycopg  # noqa: E402
from psycopg import sql  # noqa: E402

from gen_synthetic import LATE_PORTS, generate  # noqa: E402
from netlogs.aggregate import aggregate, load  # noqa: E402
from netlogs.clean import clean  # noqa: E402
from netlogs.db import connect, init_db, read_sql, split_sections  # noqa: E402
from netlogs.ingest import ingest  # noqa: E402
from netlogs.validate import validate  # noqa: E402

OUT: list[str] = []


def emit(line: str = "") -> None:
    print(line, flush=True)
    OUT.append(line)


def table(headers, rows) -> None:
    emit("| " + " | ".join(headers) + " |")
    emit("|" + "|".join("---" for _ in headers) + "|")
    for r in rows:
        emit("| " + " | ".join(str(c) for c in r) + " |")
    emit()


def scalar(conn, query, params=None):
    found = conn.execute(query, params).fetchone()
    return next(iter(found.values())) if found else None


def timed(times: dict, name: str, fn, *args):
    t = time.perf_counter()
    result = fn(*args)
    times[name] = time.perf_counter() - t
    return result


# Same comparison the tests use: the mart must equal a fresh GROUP BY over staging.
_ORACLE = """
WITH oracle AS (
    SELECT event_ts::date AS event_date, src_ip, count(*)::bigint AS total_events,
           COALESCE(sum(bytes), 0)::bigint AS total_bytes, avg(bytes)::double precision AS avg_bytes,
           count(*) FILTER (WHERE status IN ('TIMEOUT', 'RESET'))::bigint AS error_events
    FROM stg_network_logs GROUP BY 1, 2
), mart AS (
    SELECT event_date, src_ip, total_events, total_bytes, avg_bytes, error_events FROM mart_daily_network_stats
)
SELECT (SELECT count(*) FROM (SELECT * FROM oracle EXCEPT SELECT * FROM mart) a) AS missing,
       (SELECT count(*) FROM (SELECT * FROM mart EXCEPT SELECT * FROM oracle) b) AS extra
"""

# Order-insensitive content digest, cheap enough for a million rows.
_DIGEST = {
    "staging": "SELECT count(*) AS n, coalesce(sum(hashtextextended(ROW(batch_id, source_record_id, event_ts, "
               "src_ip, dst_ip, port, bytes, bytes_imputed, protocol, status)::text, 0)::numeric), 0) AS h "
               "FROM stg_network_logs",
    "quarantine": "SELECT count(*) AS n, coalesce(sum(hashtextextended(ROW(batch_id, source_record_id, "
                  "rejection_reason, kept_source_record_id, original_record)::text, 0)::numeric), 0) AS h "
                  "FROM rejected_network_logs",
    "mart": "SELECT count(*) AS n, coalesce(sum(hashtextextended(ROW(event_date, src_ip, total_events, "
            "total_bytes, avg_bytes, error_events)::text, 0)::numeric), 0) AS h FROM mart_daily_network_stats",
}


def digest(conn) -> dict:
    return {k: tuple(conn.execute(q).fetchone().values()) for k, q in _DIGEST.items()}


def table_sizes(conn) -> dict:
    sizes = {}
    for t in ("raw_network_logs", "rejected_network_logs", "mart_batch_work"):
        sizes[t] = int(scalar(conn, "SELECT pg_total_relation_size(%s::regclass)", (t,)))
    for t in ("stg_network_logs", "mart_daily_network_stats"):   # partitioned: add up the partitions
        sizes[t] = int(scalar(conn, "SELECT coalesce(sum(pg_total_relation_size(inhrelid)), 0) "
                                    "FROM pg_inherits WHERE inhparent = %s::regclass", (t,)))
    return sizes


def mb(n) -> str:
    return f"{n / 1024 / 1024:,.1f}"


def explain_aggregate(conn, batch_id: str) -> list[str]:
    """EXPLAIN ANALYZE of the recompute insert in aggregation.sql, rolled back. It runs the file's own
    statements, so the plan is the one the aggregate step really uses."""
    stmts = split_sections(read_sql("aggregation.sql"))["aggregate"]
    params = {"batch_id": batch_id}
    assert re.fullmatch(r"[0-9a-f]{64}", batch_id)   # our own sha256, safe to inline
    recompute = stmts[2].replace("%(batch_id)s", f"'{batch_id}'")   # EXPLAIN is sent without bind parameters
    with conn.transaction(force_rollback=True):
        conn.execute(stmts[0], params)   # affected dates
        conn.execute(stmts[1], params)   # clear the batch's work rows
        rows = conn.execute("EXPLAIN (ANALYZE, BUFFERS) " + recompute).fetchall()
    return [r["QUERY PLAN"] for r in rows]


def partitions_in_plan(plan: list[str]):
    listed, executed = set(), set()
    for line in plan:
        m = re.search(r" on (stg_network_logs_\d{6})\b", line)
        if m:
            listed.add(m.group(1))
            if "never executed" not in line:
                executed.add(m.group(1))
    return sorted(listed), sorted(executed)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--rows", type=int, default=1_030_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--late-rows", type=int, default=2000, help="size of the late-arriving batch")
    ap.add_argument("--schema", default="netlogs_bench")
    ap.add_argument("--regen", action="store_true", help="regenerate the data file even if it exists")
    ap.add_argument("--analyze", action="store_true", help="run ANALYZE on staging between clean and aggregate")
    ap.add_argument("--replay", action="store_true", help="also replay validate..load and compare content digests")
    ap.add_argument("--out", help="also write the report to this Markdown file")
    args = ap.parse_args()

    if not re.fullmatch(r"[a-z0-9_]*bench[a-z0-9_]*", args.schema):
        sys.exit("--schema must be lower case and contain 'bench', it is dropped on every run")
    url = os.environ.get("DATABASE_URL") or sys.exit("DATABASE_URL is not set")
    os.environ["NETLOGS_SCHEMA"] = args.schema

    # ---- data
    data = ROOT / "data" / f"synthetic_{args.rows}.csv"
    expected_path = data.with_suffix(".expected.json")
    if args.regen or not data.exists() or not expected_path.exists():
        t = time.perf_counter()
        generate(data, args.rows, args.seed)
        print(f"generated {data.name} in {time.perf_counter() - t:.1f}s", file=sys.stderr)
    expected = json.loads(expected_path.read_text(encoding="utf-8"))

    # ---- fresh schema
    with psycopg.connect(url, autocommit=True) as admin:
        admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(args.schema)))
    checks: list[tuple[str, bool, str]] = []

    with connect() as conn:
        init_db(conn)
        version = scalar(conn, "SHOW server_version")

        # ---- main batch, every step timed
        times: dict[str, float] = {}
        batch_id = timed(times, "ingest", ingest, conn, data)
        timed(times, "validate", validate, conn, batch_id)
        timed(times, "clean", clean, conn, batch_id)
        if args.analyze:
            timed(times, "analyze", conn.execute, "ANALYZE stg_network_logs")
        timed(times, "aggregate", aggregate, conn, batch_id)
        timed(times, "load", load, conn, batch_id)
        total_s = sum(times.values())
        rows = args.rows

        # ---- correctness against the generator's expected counts
        raw = scalar(conn, "SELECT count(*) FROM raw_network_logs")
        staged = scalar(conn, "SELECT count(*) FROM stg_network_logs")
        reasons = {r["rejection_reason"]: r["n"] for r in conn.execute(
            "SELECT rejection_reason, count(*) AS n FROM rejected_network_logs GROUP BY 1").fetchall()}
        imputed = scalar(conn, "SELECT count(*) FROM stg_network_logs WHERE bytes_imputed")
        mart_rows = scalar(conn, "SELECT count(*) FROM mart_daily_network_stats")
        groups = scalar(conn, "SELECT count(*) FROM (SELECT 1 FROM stg_network_logs "
                              "GROUP BY event_ts::date, src_ip) g")
        events = int(scalar(conn, "SELECT coalesce(sum(total_events), 0) FROM mart_daily_network_stats"))
        diff = conn.execute(_ORACLE).fetchone()
        checks += [
            ("raw rows equal the file", raw == rows, f"{raw:,} of {rows:,}"),
            ("staged rows match", staged == expected["staged"], f"{staged:,} vs expected {expected['staged']:,}"),
            ("rejects by reason match", reasons == expected["rejects"],
             "" if reasons == expected["rejects"] else f"got {reasons}"),
            ("raw = staged + rejected", raw == staged + sum(reasons.values()), ""),
            ("imputed rows match", imputed == expected["bytes_imputed"], f"{imputed:,}"),
            ("mart rows = distinct (date, src_ip) in staging", mart_rows == groups, f"{mart_rows:,}"),
            ("mart events = staged rows", events == staged, f"{events:,}"),
            ("mart equals a fresh GROUP BY over staging", diff == {"missing": 0, "extra": 0}, str(dict(diff))),
        ]

        # ---- optional replay of everything after ingest
        replay_times: dict[str, float] = {}
        if args.replay:
            before = digest(conn)
            for name, fn in (("validate", validate), ("clean", clean), ("aggregate", aggregate), ("load", load)):
                timed(replay_times, name, fn, conn, batch_id)
            checks.append(("replay leaves staging, quarantine and mart unchanged", digest(conn) == before, ""))

        sizes = table_sizes(conn)

        # ---- late-arriving batch: a few days of one month, old dates the mart already has
        late = ROOT / "data" / f"synthetic_late_{args.late_rows}.csv"
        late_days = [date(2024, 9, 10) + timedelta(n) for n in range(3)]
        generate(late, args.late_rows, args.seed + 1, days=late_days, ports=LATE_PORTS, defects=False)
        t_before = scalar(conn, "SELECT clock_timestamp()")
        mart_before = scalar(conn, "SELECT count(*) FROM mart_daily_network_stats")
        ltimes: dict[str, float] = {}
        late_id = timed(ltimes, "ingest", ingest, conn, late)
        timed(ltimes, "validate", validate, conn, late_id)
        timed(ltimes, "clean", clean, conn, late_id)
        plan = explain_aggregate(conn, late_id)
        agg = timed(ltimes, "aggregate", aggregate, conn, late_id)
        timed(ltimes, "load", load, conn, late_id)
        rewritten = scalar(conn, "SELECT count(*) FROM mart_daily_network_stats WHERE computed_at >= %s", (t_before,))
        mart_after = scalar(conn, "SELECT count(*) FROM mart_daily_network_stats")
        listed, executed = partitions_in_plan(plan)
        diff = conn.execute(_ORACLE).fetchone()
        checks += [
            ("late batch: only its own dates are recomputed",
             bool(agg.details["affected_dates"])
             and set(agg.details["affected_dates"]) <= {d.isoformat() for d in late_days},
             str(agg.details["affected_dates"])),
            ("late batch: mart still equals a fresh GROUP BY", diff == {"missing": 0, "extra": 0}, str(dict(diff))),
            ("late batch: one partition scanned", len(executed) == 1, f"scanned {executed} of {len(listed)} listed"),
        ]

    # ---- report
    emit("# Benchmark")
    emit()
    emit(f"- run: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}, PostgreSQL {version}, "
         f"Python {platform.python_version()} on {platform.system()}")
    emit(f"- data: {rows:,} synthetic rows, seed {args.seed}, {data.stat().st_size / 1024 / 1024:,.0f} MB CSV, "
         f"Zipf-skewed src_ip, {staged:,} staged, {sum(reasons.values()):,} rejected, "
         f"{mart_rows:,} mart rows ({groups:,} groups)")
    emit(f"- ANALYZE between clean and aggregate: {'yes' if args.analyze else 'no (as the pipeline runs)'}")
    emit()
    emit("## Steps on the full batch")
    emit()
    table(["step", "seconds", "rows/s"], [(k, f"{v:,.2f}", f"{rows / v:,.0f}" if v else "")
                                          for k, v in times.items()] +
          [("**total**", f"**{total_s:,.2f}**", f"**{rows / total_s:,.0f}**")])
    if replay_times:
        emit("Replay (validate, clean, aggregate, load again on the same batch):")
        emit()
        table(["step", "seconds"], [(k, f"{v:,.2f}") for k, v in replay_times.items()])
    emit("## Late-arriving batch")
    emit()
    emit(f"{args.late_rows:,} rows on {', '.join(d.isoformat() for d in late_days)}, "
         f"{len(agg.details['affected_dates'])} affected dates.")
    emit()
    table(["step", "seconds"], [(k, f"{v:,.3f}") for k, v in ltimes.items()])
    emit(f"- mart rows rewritten: {rewritten:,} of {mart_after:,} ({mart_before:,} before the batch)")
    emit(f"- staging partitions in the plan: {len(listed)}, executed: {len(executed)} {executed}")
    emit(f"- {next((line.strip() for line in plan if 'Execution Time' in line), 'no execution time found')}")
    emit()
    emit("```")
    for line in plan:
        emit(line)
    emit("```")
    emit()
    emit("## Size on disk")
    emit()
    total_bytes = sum(sizes.values())
    table(["table", "MB", "bytes/row"], [(t, mb(n), f"{n / rows:,.0f}") for t, n in sizes.items()] +
          [("**total**", f"**{mb(total_bytes)}**", f"**{total_bytes / rows:,.0f}**")])
    emit("## Capacity at this rate (single node, linear extrapolation)")
    emit()
    rate = rows / total_s
    emit(f"- end to end: {rate:,.0f} rows/s, so 1 billion rows take about {1e9 / rate / 3600:,.1f} hours "
         f"({1e9 / rate / 86400:,.1f} days) of continuous processing")
    emit(f"- storage: about {total_bytes / rows:,.0f} bytes per input row across all layers, "
         f"so 1 billion rows is about {total_bytes / rows * 1e9 / 1e12:,.2f} TB")
    emit(f"- late batch of {args.late_rows:,} rows end to end: {sum(ltimes.values()):,.2f}s")
    emit()
    emit("## Checks")
    emit()
    table(["check", "result", "detail"], [(n, "PASS" if ok else "**FAIL**", d) for n, ok, d in checks])

    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text("\n".join(OUT) + "\n", encoding="utf-8")
    failed = [n for n, ok, _ in checks if not ok]
    if failed:
        print(f"\n{len(failed)} check(s) failed", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Seeded synthetic network logs with the same defect mix as network_logs_dirty.csv. Stdlib only.

    python scripts/gen_synthetic.py --rows 1030000 --out data/synthetic_1m.csv

Rates are the real file's counts divided by 10,300, and each row has at most one defect, like the
real file. Duplicates are exact copies of earlier valid rows, a few with the status blanked like the
conflicting groups in the real file. src_ip is Zipf-skewed over a few thousand addresses, so many
(date, src_ip) groups hold several events, which the real file does not. The real file has exactly
one event per group, so it says nothing about aggregation at scale.

Valid keys (timestamp, src_ip, dst_ip, port) are unique inside the file, so the only duplicates are
the injected ones. The IP pools differ from the real file's, so the two files can be loaded as
separate, disjoint batches. Next to the CSV a .expected.json records what a correct pipeline must
produce (rejects by reason, staged rows, imputed rows), and benchmark.py checks the database
against it.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from bisect import bisect
from collections import Counter
from datetime import date, timedelta
from itertools import accumulate
from pathlib import Path

HEADER = ["timestamp", "src_ip", "dst_ip", "port", "bytes", "protocol", "status", "label", "anomaly_type"]

REAL_ROWS = 10300
# Per-row defects, counted in the real file (profile.txt). Each row gets at most one of them.
DEFECT_COUNTS = {
    "ts_empty": 62, "ts_invalid": 128, "ts_oor": 100,
    "src_empty": 41, "src_invalid": 37, "dst_empty": 40, "dst_invalid": 48,
    "port_empty": 42, "port_nonint": 20, "port_oor": 63,
    "bytes_neg": 50, "bytes_empty": 35,
}
DUP_RATE = 288 / REAL_ROWS             # extra rows sharing a raw key
STATUS_EMPTY_RATE = 234 / REAL_ROWS    # not a rejection, set to UNKNOWN by cleaning
CONFLICT_SHARE = 7 / 280               # duplicate groups whose copy lost its status in the real file

INVALID_TS = [("2024/01/01 12:00:00", 35), ("2024-13-45 25:70:70", 30), ("2024-02-30 12:00:00", 23),
              ("01-01-2024 12:00:00", 21), ("not-a-timestamp", 19)]
BAD_IP = ["300.200.100.50", "999.999.999.999", "192.168.1", "192.168.1.256", "not.an.ip", "192.168.1.1.1"]
PORT_OOR = [("-1", 21), ("0", 17), ("65536", 13), ("99999", 12)]
OOR_YEARS = [y for y in range(2014, 2035) if y != 2024]

PORTS = [22, 53, 80, 123, 443, 445, 3306, 3389, 5432, 8080]
LATE_PORTS = [9001, 9002, 9003, 9004]  # a late batch uses these, so its keys cannot meet the main file's
PROTOCOLS = ["TCP", "UDP", "ICMP", "HTTP", "HTTPS", "DNS", "SSH", "FTP"]
STATUSES = ["SUCCESS", "TIMEOUT", "RESET", "REFUSED", "UNREACHABLE", "ERROR"]
ANOMALIES = ["brute_force", "ddos", "data_exfil", "port_scan"]

_NAMES = list(DEFECT_COUNTS)
_CUM = list(accumulate(c / REAL_ROWS for c in DEFECT_COUNTS.values()))
_RESERVOIR = 20_000


def _pick_defect(u: float):
    i = bisect(_CUM, u)
    return _NAMES[i] if i < len(_NAMES) else None


def _weighted(rng: random.Random, pairs):
    values, weights = zip(*pairs)
    return rng.choices(values, weights)[0]


def _corrupt(rng: random.Random, r: list, name: str) -> None:
    if name == "ts_empty":
        r[0] = ""
    elif name == "ts_invalid":
        r[0] = _weighted(rng, INVALID_TS)
    elif name == "ts_oor":
        r[0] = f"{rng.choice(OOR_YEARS)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d} 00:00:00"
    elif name == "src_empty":
        r[1] = ""
    elif name == "src_invalid":
        r[1] = rng.choice(BAD_IP)
    elif name == "dst_empty":
        r[2] = ""
    elif name == "dst_invalid":
        r[2] = rng.choice(BAD_IP)
    elif name == "port_empty":
        r[3] = ""
    elif name == "port_nonint":
        r[3] = "abc"
    elif name == "port_oor":
        r[3] = _weighted(rng, PORT_OOR)
    elif name == "bytes_neg":
        r[4] = str(-rng.randint(1, 10_000))
    elif name == "bytes_empty":
        r[4] = ""


def generate(path, rows: int, seed: int = 42, ips: int = 4000, zipf: float = 1.1, days=None,
             ports=PORTS, defects: bool = True) -> dict:
    """Write rows data rows to path and return the expected-results dict (also saved as JSON).

    days: dates to spread the events over, default all of 2024. defects=False gives a clean file,
    which is what a late-arriving batch looks like here."""
    rng = random.Random(seed)
    src_pool = [f"10.200.{i // 250}.{i % 250 + 1}" for i in range(ips)]
    dst_pool = [f"10.201.0.{i}" for i in range(1, 201)]
    cum = list(accumulate(1 / (rank + 1) ** zipf for rank in range(ips)))
    top = cum[-1]
    day_prefix = [d.isoformat() + " " for d in (days or [date(2024, 1, 1) + timedelta(n) for n in range(366)])]

    def make() -> list:
        sec = rng.randrange(86400)
        h, rem = divmod(sec, 3600)
        m, s = divmod(rem, 60)
        return [rng.choice(day_prefix) + f"{h:02d}:{m:02d}:{s:02d}",
                src_pool[bisect(cum, rng.random() * top)], rng.choice(dst_pool),
                str(rng.choice(ports)), str(rng.randint(284, 10_485_481)),
                rng.choice(PROTOCOLS), rng.choice(STATUSES),
                "malicious" if rng.random() < 0.048 else "benign",
                rng.choice(ANOMALIES) if rng.random() < 0.039 else ""]

    counts, seen, reservoir = Counter(), set(), []
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        out = csv.writer(fh, lineterminator="\r\n")
        out.writerow(HEADER)
        for _ in range(rows):
            if defects and reservoir and rng.random() < DUP_RATE:
                copy = list(rng.choice(reservoir))
                if rng.random() < CONFLICT_SHARE:
                    copy[6] = ""
                counts["duplicate"] += 1
                out.writerow(copy)
                continue
            r = make()
            while (key := (r[0], r[1], r[2], r[3])) in seen:   # keep every generated key unique
                r = make()
            seen.add(key)
            name = None
            if defects:
                if rng.random() < STATUS_EMPTY_RATE:
                    r[6] = ""
                name = _pick_defect(rng.random())
            if name:
                _corrupt(rng, r, name)
                counts[name] += 1
            if defects and name in (None, "bytes_empty"):       # rows that pass every row-level check
                if len(reservoir) < _RESERVOIR:
                    reservoir.append(r)
                elif rng.random() < 0.05:
                    reservoir[rng.randrange(_RESERVOIR)] = r
            out.writerow(r)

    rejects = {
        "INVALID_TIMESTAMP": counts["ts_empty"] + counts["ts_invalid"],
        "TIMESTAMP_OUT_OF_RANGE": counts["ts_oor"],
        "MISSING_REQUIRED_FIELD": counts["src_empty"] + counts["dst_empty"],
        "INVALID_IP": counts["src_invalid"] + counts["dst_invalid"],
        "INVALID_PORT": counts["port_empty"] + counts["port_nonint"] + counts["port_oor"],
        "NEGATIVE_BYTES": counts["bytes_neg"],
        "DUPLICATE_RECORD": counts["duplicate"],
    }
    expected = {"rows": rows, "seed": seed, "rejects": rejects, "staged": rows - sum(rejects.values()),
                "bytes_imputed": counts["bytes_empty"], "injected": dict(counts),
                "bad_timestamp_rate": (rejects["INVALID_TIMESTAMP"] + rejects["TIMESTAMP_OUT_OF_RANGE"]) / rows}
    path.with_suffix(".expected.json").write_text(json.dumps(expected, indent=2), encoding="utf-8")
    return expected


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--rows", type=int, default=1_030_000, help="data rows (default 100x the real file)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="data/synthetic_1m.csv")
    ap.add_argument("--ips", type=int, default=4000, help="size of the src_ip pool")
    ap.add_argument("--zipf", type=float, default=1.1, help="skew of src_ip popularity")
    args = ap.parse_args()
    exp = generate(args.out, args.rows, args.seed, args.ips, args.zipf)
    print(f"wrote {args.out}: {exp['rows']:,} rows, {exp['staged']:,} expected staged, "
          f"{sum(exp['rejects'].values()):,} expected rejected", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

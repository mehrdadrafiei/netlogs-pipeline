"""Command line entry point:  python -m netlogs.cli <command> [options]

Configuration (environment): DATABASE_URL (required), NETLOGS_SCHEMA (optional, isolates tables in
a schema), NETLOGS_TS_GATE, NETLOGS_MIN_CLEAN_RATIO, NETLOGS_SLOW_STEP_SECONDS.
NETLOGS_FAIL_AT=<step>:<point> (for example clean:after_sql) makes that step fail on purpose, for
recovery tests and demos. Leave it unset otherwise.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from .aggregate import aggregate, load
from .clean import clean
from .db import (EXIT_FAILED, EXIT_GATE_STOP, EXIT_LOCKED, EXIT_OK, EXIT_USAGE, STEPS, ConfigError,
                 GateStop, LockHeld, StepError, connect, init_db, log_event, pipeline_lock,
                 setup_logging, short_error)
from .ingest import file_sha256, ingest
from .report import report
from .validate import validate

_EPILOG = """exit codes: 0 ok | 1 step or command failed | 2 bad arguments or configuration |
3 stopped by the timestamp quality gate | 4 another run holds the lock"""

_BATCH_STEPS = {"validate": validate, "clean": clean, "aggregate": aggregate, "load": load}


def _batch_id(args: argparse.Namespace) -> str:
    return args.batch_id or file_sha256(args.file)


def cmd_init_db(args) -> int:
    with connect() as conn, pipeline_lock(conn):
        init_db(conn)
    log_event("INFO", "init_db_done")
    return EXIT_OK


def cmd_ingest(args) -> int:
    with connect() as conn, pipeline_lock(conn):
        print(ingest(conn, args.file))  # batch_id on stdout, logs on stderr
    return EXIT_OK


def cmd_batch_step(args) -> int:
    batch_id = _batch_id(args)
    with connect() as conn, pipeline_lock(conn):
        _BATCH_STEPS[args.command](conn, batch_id)
    return EXIT_OK


def cmd_run(args) -> int:
    """Run ingest..load for a file. Every step is idempotent, so running it again is always safe.
    --from-step starts at a later step (after a failure, say). --retries N retries a failed step up to
    N times before giving up: a failed step rolled back completely, so a retry starts clean."""
    batch_id = file_sha256(args.file)
    with connect() as conn, pipeline_lock(conn):
        for step in STEPS[STEPS.index(args.from_step or "ingest"):]:
            for attempt in range(args.retries + 1):
                try:
                    if step == "ingest":
                        ingest(conn, args.file)
                    else:
                        _BATCH_STEPS[step](conn, batch_id)
                    break
                except (GateStop, StepError):  # deterministic, a retry cannot change the outcome
                    raise
                except Exception as exc:
                    if attempt == args.retries:
                        raise
                    log_event("WARNING", "step_retry", step=step, batch_id=batch_id, attempt=attempt + 1,
                              error=short_error(exc))
                    time.sleep(args.retry_delay)
    print(batch_id)
    return EXIT_OK


def cmd_report(args) -> int:
    with connect() as conn:
        report(conn, _batch_id(args), args.out)
    return EXIT_OK


def cmd_test(args) -> int:
    import pytest  # imported here so the other commands do not need it

    tests_dir = Path(__file__).resolve().parents[2] / "tests"
    return EXIT_OK if pytest.main([str(tests_dir), *args.pytest_args]) == 0 else EXIT_FAILED


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="netlogs", description="Network logs data pipeline",
                                     epilog=_EPILOG, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="create or update tables, functions and partitions").set_defaults(func=cmd_init_db)

    p = sub.add_parser("ingest", help="load a CSV into the raw layer and print its batch_id")
    p.add_argument("--file", required=True)
    p.set_defaults(func=cmd_ingest)

    for name, text in (("validate", "data-quality checks and the timestamp gate"),
                       ("clean", "raw -> staging and quarantine"),
                       ("aggregate", "recompute affected dates into the batch work table"),
                       ("load", "swap the affected dates into the mart")):
        p = sub.add_parser(name, help=text)
        group = p.add_mutually_exclusive_group(required=True)
        group.add_argument("--batch-id")
        group.add_argument("--file", help="the batch is identified by the file hash")
        p.set_defaults(func=cmd_batch_step)

    p = sub.add_parser("run", help="ingest, validate, clean, aggregate and load a file")
    p.add_argument("--file", required=True)
    p.add_argument("--from-step", choices=STEPS, help="start at this step (default: ingest)")
    p.add_argument("--retries", type=int, default=0, help="retry a failed step this many times (default: 0)")
    p.add_argument("--retry-delay", type=float, default=5.0, help="seconds between retries (default: 5)")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("report", help="print the data-quality report for a batch")
    group = p.add_mutually_exclusive_group(required=True)
    group.add_argument("--batch-id")
    group.add_argument("--file")
    p.add_argument("--out", help="write the Markdown report to this path instead of stdout")
    p.set_defaults(func=cmd_report)

    sub.add_parser("test", help="run the pytest suite (extra arguments are passed to pytest)").set_defaults(func=cmd_test)
    return parser


def main(argv: list[str] | None = None) -> int:
    setup_logging()
    parser = build_parser()
    args, extra = parser.parse_known_args(argv)  # exits with 2 on bad arguments
    if extra and args.command != "test":
        parser.error(f"unrecognized arguments: {' '.join(extra)}")
    args.pytest_args = extra  # only used by `test`, which forwards them to pytest
    try:
        return args.func(args)
    except GateStop as exc:
        log_event("ERROR", "pipeline_stopped_by_gate", command=args.command, reason=str(exc))
        return EXIT_GATE_STOP
    except LockHeld as exc:
        log_event("ERROR", "lock_held", command=args.command, error=str(exc))
        return EXIT_LOCKED
    except ConfigError as exc:
        log_event("ERROR", "config_error", command=args.command, error=str(exc))
        return EXIT_USAGE
    except Exception as exc:  # the failing step has already been logged by run_step
        log_event("ERROR", "command_failed", command=args.command, error=short_error(exc))
        return EXIT_FAILED


if __name__ == "__main__":
    sys.exit(main())
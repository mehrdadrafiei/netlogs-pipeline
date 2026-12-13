"""The shipped analytical queries (sql/analytics.sql) on small known data."""
from __future__ import annotations

from datetime import date

import pytest

from helpers import MIXED_MEDIAN, analytics, row, write_csv
from netlogs.cli import main
from netlogs.db import EXIT_OK


def test_q1_top_error_sources(db, full_run):
    # 10.0.0.1 has a TIMEOUT and a RESET, 10.0.0.4 the TIMEOUT of the kept duplicate.
    # ERROR and UNKNOWN are not error events, and IPs without errors are not listed.
    got = [(r["src_ip"], r["total_error_events"]) for r in analytics(db, 1)]
    assert got == [("10.0.0.1", 2), ("10.0.0.4", 1)]


def test_q1_tie_break_does_not_depend_on_the_database_collation(db, tmp_path):
    # Both IPs have one error. A locale collation ignores dots and sorts 10.0.0.1 first,
    # the C collation compares bytes and sorts 1.2.3.4 first. The query must give the C order.
    rows = [row("2024-03-03 10:00:00", "10.0.0.1", "10.1.1.1", 80, 10, status="TIMEOUT"),
            row("2024-03-03 10:00:01", "1.2.3.4", "10.1.1.1", 80, 10, status="TIMEOUT")]
    assert main(["run", "--file", str(write_csv(tmp_path / "tie.csv", rows))]) == EXIT_OK
    assert [r["src_ip"] for r in analytics(db, 1)] == ["1.2.3.4", "10.0.0.1"]


def test_q1_returns_at_most_five_rows(db, tmp_path):
    rows = [row(f"2024-03-03 10:00:0{i}", f"10.5.0.{i + 1}", "10.1.1.1", 80, 10, status="RESET") for i in range(8)]
    assert main(["run", "--file", str(write_csv(tmp_path / "many.csv", rows))]) == EXIT_OK
    got = [r["src_ip"] for r in analytics(db, 1)]
    assert got == [f"10.5.0.{i}" for i in range(1, 6)]


def test_q2_daily_rank_by_bytes(db, full_run):
    day = [r for r in analytics(db, 2) if r["event_date"] == date(2024, 1, 5)]
    assert [(r["src_ip"], r["total_bytes"], r["daily_rank"]) for r in day] == [
        ("10.0.0.1", 400 + MIXED_MEDIAN, 1), ("10.0.0.2", 500, 2)]
    # ranks restart every day
    first_of_each_day = {}
    for r in analytics(db, 2):
        first_of_each_day.setdefault(r["event_date"], r["daily_rank"])
    assert set(first_of_each_day.values()) == {1}


def test_q2_equal_bytes_share_a_rank_and_skip_the_next(db, tmp_path):
    rows = [row("2024-03-03 10:00:00", "10.0.0.1", "10.1.1.1", 80, 500),
            row("2024-03-03 10:00:01", "10.0.0.2", "10.1.1.1", 80, 500),
            row("2024-03-03 10:00:02", "10.0.0.3", "10.1.1.1", 80, 100)]
    assert main(["run", "--file", str(write_csv(tmp_path / "ranks.csv", rows))]) == EXIT_OK
    assert [(r["src_ip"], r["daily_rank"]) for r in analytics(db, 2)] == [
        ("10.0.0.1", 1), ("10.0.0.2", 1), ("10.0.0.3", 3)]


def test_q3_seven_day_moving_average_uses_a_calendar_spine(db, full_run):
    got = analytics(db, 3)
    # the spine runs from the first to the last mart date, 2024-01-05 .. 2024-12-31
    assert len(got) == 362
    assert (got[0]["event_date"], got[-1]["event_date"]) == (date(2024, 1, 5), date(2024, 12, 31))
    # 4 events on the first day, then empty days count as zero and the window grows to 7
    head = [(r["daily_events"], float(r["ma7_events"]), r["window_days"]) for r in got[:3]]
    assert head == [(4, pytest.approx(4.0), 1), (0, pytest.approx(2.0), 2), (0, pytest.approx(1.33), 3)]
    assert max(r["window_days"] for r in got) == 7
    # filler day: 100 events on 2024-06-15, so the average is that day's events over the 7-day window
    june = {r["event_date"]: r for r in got}
    assert june[date(2024, 6, 15)]["daily_events"] == 100
    assert float(june[date(2024, 6, 15)]["ma7_events"]) == pytest.approx(100 / 7, abs=0.01)
    assert sum(r["daily_events"] for r in got) == 108

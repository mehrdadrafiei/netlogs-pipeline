"""The SQL parsing helpers and the integer edge cases of the bytes column."""
from __future__ import annotations

from datetime import datetime

import pytest

from helpers import row, scalar, write_csv
from netlogs.cli import main
from netlogs.db import EXIT_OK

TS_CASES = [
    ("2024-01-01 00:00:00", datetime(2024, 1, 1)),
    ("2024-12-31 23:59:59", datetime(2024, 12, 31, 23, 59, 59)),
    ("2024-02-29 12:00:00", datetime(2024, 2, 29, 12)),       # leap day
    ("2023-02-29 12:00:00", None),                            # not a leap year
    ("2024-02-30 12:00:00", None),
    ("2024-04-31 00:00:00", None),
    ("2024-13-45 25:70:70", None),
    ("2024/01/01 12:00:00", None),
    ("01-01-2024 12:00:00", None),
    ("2024-01-01 24:00:00", None),
    ("2024-01-01 12:00:00.5", None),                          # fractional seconds are not in the contract
    ("2024-01-01T12:00:00", None),
    (" 2024-01-01 12:00:00", None),                           # trimming happens in the view, not here
    ("0999-01-01 00:00:00", None),
    ("not-a-timestamp", None),
    ("", None),
]


@pytest.mark.parametrize("text, expected", TS_CASES)
def test_parse_ts_strict(db, text, expected):
    assert scalar(db, "SELECT parse_ts_strict(%s::text)", (text,)) == expected


def test_parse_ts_strict_of_null_is_null(db):
    assert scalar(db, "SELECT parse_ts_strict(NULL::text)") is None


INT_CASES = [
    ("123", 123), ("0", 0), ("-5", -5), ("007", 7),
    ("9" * 30, int("9" * 30)),
    ("9" * 31, None),                                          # longer than the guard allows
    ("5.0", None), ("1e3", None), ("+5", None), ("abc", None), ("", None), ("1 2", None),
]


@pytest.mark.parametrize("text, expected", INT_CASES)
def test_parse_int_strict(db, text, expected):
    got = scalar(db, "SELECT parse_int_strict(%s::text)", (text,))
    assert (got is None) if expected is None else (got == expected)


IP_CASES = [
    ("10.0.0.1", True), ("255.255.255.255", True), ("0.0.0.0", True),
    ("256.1.1.1", False), ("192.168.1.256", False), ("192.168.1", False), ("1.2.3.4.5", False),
    ("01.2.3.4", False), ("999.999.999.999", False), ("not.an.ip", False), ("", False), ("1.2.3.4 ", False),
    ("::1", False),
]


@pytest.mark.parametrize("text, expected", IP_CASES)
def test_is_ipv4(db, text, expected):
    assert scalar(db, "SELECT is_ipv4(%s::text)", (text,)) is expected


def test_is_ipv4_of_null_is_false(db):
    assert scalar(db, "SELECT is_ipv4(NULL::text)") is False


def test_bytes_edge_cases_are_classified_not_errors(db, tmp_path):
    big = 9223372036854775807  # BIGINT max
    rows = [
        row("2024-05-01 00:00:01", "10.2.0.1", "10.2.1.1", 80, big),                    # 1 valid, exactly the max
        row("2024-05-01 00:00:02", "10.2.0.2", "10.2.1.1", 80, big + 1),                # 2 too large, treated as missing
        row("2024-05-01 00:00:03", "10.2.0.3", "10.2.1.1", 80, "-9999999999999999999999"),  # 3 negative of any size
        row("2024-05-01 00:00:04", "10.2.0.4", "10.2.1.1", 80, "5.0"),                  # 4 not an integer, missing
        row("2024-05-01 00:00:05", "10.2.0.5", "10.2.1.1", 80, "1e3"),                  # 5 not an integer, missing
        row("2024-05-01 00:00:06", "10.2.0.6", "10.2.1.1", 80, 10),                     # 6
        row("2024-05-01 00:00:07", "10.2.0.7", "10.2.1.1", 80, 20),                     # 7
        row("2024-05-01 00:00:08", "10.2.0.8", "10.2.1.1", 80, 30),                     # 8
    ]
    path = write_csv(tmp_path / "bytes.csv", rows)
    assert main(["run", "--file", str(path)]) == EXIT_OK

    # usable values are 10, 20, 30 and the max, so percentile_disc(0.5) is 20
    stg = {r["source_record_id"]: r for r in db.execute(
        "SELECT source_record_id, bytes, bytes_imputed FROM stg_network_logs").fetchall()}
    assert sorted(stg) == [1, 2, 4, 5, 6, 7, 8]
    assert stg[1]["bytes"] == big and not stg[1]["bytes_imputed"]
    for sid in (2, 4, 5):
        assert stg[sid]["bytes"] == 20 and stg[sid]["bytes_imputed"], sid
    assert scalar(db, "SELECT rejection_reason FROM rejected_network_logs WHERE source_record_id = 3") == "NEGATIVE_BYTES"
    assert scalar(db, "SELECT total_bytes FROM mart_daily_network_stats WHERE src_ip = '10.2.0.1'") == big

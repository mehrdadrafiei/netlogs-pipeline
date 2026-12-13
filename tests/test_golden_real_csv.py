"""Golden numbers for the provided network_logs_dirty.csv. Skipped when the file is not there
(it is never committed), so a fresh clone still has a green suite. Set NETLOGS_REAL_CSV to point
at it, or put it in data/."""
from __future__ import annotations
 
import os
from pathlib import Path
 
import pytest
 
from helpers import analytics, assert_mart_matches_staging, scalar
from netlogs.cli import main
from netlogs.db import EXIT_OK
 
_DEFAULT = Path(__file__).resolve().parents[1] / "data" / "network_logs_dirty.csv"
REAL_CSV = Path(os.environ.get("NETLOGS_REAL_CSV", _DEFAULT))
 
pytestmark = pytest.mark.skipif(not REAL_CSV.is_file(), reason="network_logs_dirty.csv not available")
 
 
def test_real_file_matches_the_profiled_numbers(db):
    assert main(["run", "--file", str(REAL_CSV)]) == EXIT_OK
 
    assert scalar(db, "SELECT count(*) FROM raw_network_logs") == 10300
    assert scalar(db, "SELECT count(*) FROM stg_network_logs") == 9382
    assert scalar(db, "SELECT count(*) FROM rejected_network_logs") == 918
 
    reasons = {r["rejection_reason"]: r["n"] for r in db.execute(
        "SELECT rejection_reason, count(*) AS n FROM rejected_network_logs GROUP BY 1").fetchall()}
    assert reasons == {"DUPLICATE_RECORD": 287, "INVALID_TIMESTAMP": 190, "INVALID_PORT": 125,
                       "TIMESTAMP_OUT_OF_RANGE": 100, "INVALID_IP": 85, "MISSING_REQUIRED_FIELD": 81,
                       "NEGATIVE_BYTES": 50}
 
    assert scalar(db, "SELECT count(*) FROM stg_network_logs WHERE bytes_imputed") == 35
    assert [r["bytes"] for r in db.execute(
        "SELECT DISTINCT bytes FROM stg_network_logs WHERE bytes_imputed").fetchall()] == [5187972]
 
    assert scalar(db, "SELECT count(*) FROM mart_daily_network_stats") == 9382
    assert scalar(db, "SELECT count(DISTINCT event_date) FROM mart_daily_network_stats") == 366
    assert scalar(db, "SELECT sum(error_events) FROM mart_daily_network_stats") == 3055
    assert scalar(db, "SELECT sum(total_bytes) FROM mart_daily_network_stats") == 48800398389
    assert_mart_matches_staging(db)
 
    # Query 1 as shipped. Four IPs have 2 errors and 3,000+ share 1, so the tie-break decides the
    # fifth row, and it must not depend on the database collation.
    top = [(r["src_ip"], r["total_error_events"]) for r in analytics(db, 1)]
    assert top == [("192.168.189.244", 2), ("192.168.213.49", 2), ("192.168.215.197", 2),
                   ("192.168.69.89", 2), ("1.143.79.174", 1)]
 
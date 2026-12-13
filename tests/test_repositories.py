"""Repositories hide the metadata SQL and join the caller's transaction."""

from datetime import datetime

import duckdb
import pytest

from retail_elt.contracts import load_contract
from retail_elt.repositories import (
    LoadLogEntry,
    LoadLogRepository,
    QuarantineRepository,
    WatermarkRepository,
)

T1 = datetime(2026, 1, 1, 9)
T2 = datetime(2026, 1, 2, 9)


@pytest.fixture
def conn():
    with duckdb.connect(":memory:") as c:
        yield c


def test_watermarks_start_empty_then_upsert(conn):
    repo = WatermarkRepository(conn)
    assert repo.get("orders") is None
    repo.set("orders", T1, now=T1)
    repo.set("orders", T2, now=T2)
    repo.set("customers", T1, now=T2)
    assert repo.get("orders") == T2
    assert repo.all() == [("customers", T1), ("orders", T2)]


def test_watermark_writes_roll_back_with_the_callers_transaction(conn):
    repo = WatermarkRepository(conn)
    conn.execute("BEGIN TRANSACTION")
    repo.set("orders", T1, now=T1)
    conn.execute("ROLLBACK")
    assert repo.get("orders") is None


def entry(batch_id, table="orders", started=T1, loaded=3):
    return LoadLogEntry(
        batch_id=batch_id,
        table_name=table,
        started_at=started,
        finished_at=started,
        extracted_rows=loaded,
        loaded_rows=loaded,
        quarantined_rows=0,
        watermark_before=None,
        watermark_after=started,
        extra_columns=None,
    )


def test_load_log_round_trips_entries(conn):
    repo = LoadLogRepository(conn)
    repo.add(entry("b2", started=T2))
    repo.add(entry("b1"))
    repo.add(entry("c1", table="customers"))
    assert [e.batch_id for e in repo.for_table("orders")] == ["b1", "b2"]
    assert repo.get("b2") == entry("b2", started=T2)
    assert repo.get("missing") is None


def test_load_log_rejects_a_duplicate_batch_id(conn):
    repo = LoadLogRepository(conn)
    repo.add(entry("b1"))
    with pytest.raises(duckdb.ConstraintException):
        repo.add(entry("b1"))


def test_quarantine_keeps_one_entry_per_bad_version(conn):
    repo = QuarantineRepository(conn)
    contract = load_contract("customers")
    bad = {"customer_id": 7, "email": "not-an-email", "updated_at": T1}
    repo.add(contract, [(bad, ["email: bad"])], batch_id="b1", now=T1)
    repo.add(contract, [(bad, ["email: bad"])], batch_id="b2", now=T2)  # re-read: skipped
    assert repo.count("customers") == 1

    refixed_then_broken = {**bad, "updated_at": T2}
    repo.add(contract, [(refixed_then_broken, ["email: bad"])], batch_id="b3", now=T2)
    assert repo.count("customers") == 2
    assert repo.count("orders") == 0

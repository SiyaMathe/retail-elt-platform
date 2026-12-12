"""Repositories hide the metadata SQL and join the caller's transaction."""

from datetime import datetime

import duckdb
import pytest

from retail_elt.repositories import WatermarkRepository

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

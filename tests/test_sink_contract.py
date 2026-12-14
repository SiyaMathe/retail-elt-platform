"""One behavioural suite, run against every Sink implementation.

If a new sink passes this file it can replace any other sink without the pipeline noticing
(the Liskov substitution principle, checked by tests rather than by hope).
"""

from datetime import datetime, timedelta

import pytest

from retail_elt.contracts import load_contract
from retail_elt.ports import Batch, QuarantinedRow, Sink
from retail_elt.sinks import DuckDBSink, InMemorySink

T1 = datetime(2026, 1, 1, 9)
T2 = T1 + timedelta(days=1)
CONTRACT = load_contract("orders")


@pytest.fixture(params=["duckdb", "memory"])
def sink(request, tmp_path):
    if request.param == "duckdb":
        with DuckDBSink(tmp_path / "w.duckdb") as wh:
            yield wh
    else:
        yield InMemorySink()


def order(order_id, updated_at=T1, status="placed", deleted_at=None):
    return {
        "order_id": order_id,
        "customer_id": 1,
        "order_ts": T1,
        "status": status,
        "created_at": T1,
        "updated_at": updated_at,
        "deleted_at": deleted_at,
    }


def batch(rows, quarantined=(), watermark_after=T1, batch_id="b1"):
    return Batch(
        contract=CONTRACT,
        rows=list(rows),
        quarantined=list(quarantined),
        batch_id=batch_id,
        started_at=T1,
        watermark_before=None,
        watermark_after=watermark_after,
        extracted=len(rows) + len(quarantined),
    )


def stored(sink, order_id):
    if isinstance(sink, InMemorySink):
        return next(r for r in sink.rows("orders") if r["order_id"] == order_id)
    cur = sink.conn.execute("SELECT * FROM raw.orders WHERE order_id = ?", [order_id])
    names = [d[0] for d in cur.description]
    return dict(zip(names, cur.fetchone(), strict=True))


def test_is_a_sink(sink):
    assert isinstance(sink, Sink)


def test_watermark_starts_empty_and_advances(sink):
    assert sink.get_watermark("orders") is None
    sink.write(batch([order(1)]))
    assert sink.get_watermark("orders") == T1


def test_none_watermark_leaves_the_stored_one_alone(sink):
    sink.write(batch([order(1)]))
    sink.write(batch([], watermark_after=None, batch_id="b2"))
    assert sink.get_watermark("orders") == T1


def test_returns_distinct_keys_and_latest_version_in_a_batch_wins(sink):
    loaded = sink.write(batch([order(1), order(1, T2, "paid"), order(2)]))
    assert loaded == 2
    assert stored(sink, 1)["status"] == "paid"


def test_older_version_never_overwrites_newer(sink):
    sink.write(batch([order(1, T2, "shipped")], watermark_after=T2))
    sink.write(batch([order(1, T1, "placed")], batch_id="b2"))
    assert stored(sink, 1)["status"] == "shipped"


def test_soft_delete_is_flagged(sink):
    sink.write(batch([order(1, T2, "cancelled", deleted_at=T2)], watermark_after=T2))
    assert stored(sink, 1)["is_deleted"] is True


def test_rewriting_the_same_batch_is_idempotent(sink):
    bad = QuarantinedRow(order(0), ["order_id: below minimum"])
    sink.write(batch([order(1)], [bad]))
    sink.write(batch([order(1)], [bad], batch_id="b2"))
    assert stored(sink, 1)["status"] == "placed"
    if isinstance(sink, InMemorySink):
        assert len(sink.quarantine["orders"]) == 1
    else:
        assert sink.quarantine.count("orders") == 1


def test_a_failing_batch_changes_nothing(sink):
    sink.write(batch([order(1)]))
    broken = {k: v for k, v in order(2, T2).items() if k != "order_id"}  # no primary key
    with pytest.raises(Exception):  # noqa: B017 - each sink raises its own error type
        sink.write(batch([broken], watermark_after=T2, batch_id="b2"))
    assert sink.get_watermark("orders") == T1
    assert stored(sink, 1)["status"] == "placed"

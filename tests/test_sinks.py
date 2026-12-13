"""Sink adapters behave identically behind the Sink protocol."""

from datetime import datetime

from retail_elt.contracts import load_contract
from retail_elt.ports import Batch, QuarantinedRow, Sink
from retail_elt.warehouse import DuckDBSink, Warehouse

T1 = datetime(2026, 1, 1, 9)


def order(order_id, updated_at=T1, status="placed"):
    return {
        "order_id": order_id,
        "customer_id": 1,
        "order_ts": T1,
        "status": status,
        "created_at": T1,
        "updated_at": updated_at,
        "deleted_at": None,
    }


def test_warehouse_is_the_duckdb_sink(warehouse):
    assert DuckDBSink is Warehouse
    assert isinstance(warehouse, Sink)


def test_write_applies_rows_quarantine_watermark_and_log_together(warehouse):
    batch = Batch(
        contract=load_contract("orders"),
        rows=[order(1), order(2)],
        quarantined=[QuarantinedRow(order(0), ["order_id: 0 below minimum 1"])],
        batch_id="b1",
        started_at=T1,
        watermark_before=None,
        watermark_after=T1,
        extracted=3,
    )
    assert warehouse.write(batch) == 2
    assert warehouse.get_watermark("orders") == T1
    assert warehouse.quarantine.count("orders") == 1
    logged = warehouse.load_log.get("b1")
    assert logged is not None
    assert (logged.loaded_rows, logged.quarantined_rows) == (2, 1)

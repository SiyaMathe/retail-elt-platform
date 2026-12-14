"""The loader depends only on the Source and Sink protocols, so any adapter pair works."""

from datetime import datetime

from retail_elt.contracts import load_contract
from retail_elt.pipeline import IncrementalLoader
from retail_elt.sinks import InMemorySink

T1 = datetime(2026, 1, 1, 9)
T2 = datetime(2026, 1, 2, 9)


class ListSource:
    """A hand-written fake: the loader cannot tell it apart from Postgres."""

    def __init__(self, rows):
        self.rows = rows
        self.reads = []

    def column_names(self, table):
        return set(load_contract(table).column_names)

    def read_since(self, contract, since):
        self.reads.append(since)
        return [r for r in self.rows if since is None or r["updated_at"] >= since]

    def close(self):
        pass


def product(product_id, updated_at, price="10.00"):
    from decimal import Decimal

    return {
        "product_id": product_id,
        "sku": f"SKU-{product_id:05d}",
        "name": "Lamp",
        "category": "Home",
        "unit_price": Decimal(price),
        "created_at": T1,
        "updated_at": updated_at,
        "deleted_at": None,
    }


def test_loader_runs_against_any_source_and_sink():
    source = ListSource([product(1, T1), product(2, T2), product(3, T2, price="-1.00")])
    sink = InMemorySink()
    loader = IncrementalLoader(source, sink)

    first = loader.run("products")
    assert (first.extracted, first.loaded, first.quarantined) == (3, 2, 1)
    assert sink.get_watermark("products") == T2

    second = loader.run("products")  # inclusive watermark: re-reads the rows stamped T2
    assert source.reads == [None, T2]
    assert second.watermark_before == second.watermark_after == T2
    assert len(sink.rows("products")) == 2
    assert len(sink.quarantine["products"]) == 1  # not duplicated by the re-read


def test_run_many_loads_each_table_in_order():
    source = ListSource([product(1, T1)])
    results = IncrementalLoader(source, InMemorySink()).run_many(["products", "products"])
    assert [r.table for r in results] == ["products", "products"]

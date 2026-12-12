"""Source adapters behave identically behind the Source protocol."""

from datetime import datetime

from retail_elt.contracts import load_contract
from retail_elt.ports import Source
from retail_elt.sources import SqlSource


def test_sql_source_satisfies_the_protocol(source):
    assert isinstance(SqlSource(source), Source)


def test_sql_source_reads_everything_then_only_changes(source):
    adapter = SqlSource(source)
    contract = load_contract("customers")
    rows = adapter.read_since(contract, None)
    assert len(rows) == 20
    assert [r["updated_at"] for r in rows] == sorted(r["updated_at"] for r in rows)

    latest = rows[-1]["updated_at"]
    assert all(r["updated_at"] >= latest for r in adapter.read_since(contract, latest))
    assert adapter.read_since(contract, datetime(2100, 1, 1)) == []


def test_sql_source_reports_live_columns(source):
    assert "email" in SqlSource(source).column_names("customers")


def test_sql_source_only_disposes_engines_it_owns(source):
    SqlSource(source).close()  # borrowed engine: still usable afterwards
    assert SqlSource(source).column_names("orders")

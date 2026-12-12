"""Source adapters behave identically behind the Source protocol."""

from datetime import datetime

from retail_elt.contracts import load_contract
from retail_elt.ports import Source
from retail_elt.sources import CsvSource, SqlSource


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


CSV_HEADER = (
    "customer_id,first_name,last_name,email,city,country,segment,created_at,updated_at,"
    "deleted_at,loyalty_tier\n"
)


def write_customers_csv(folder, *lines):
    path = folder / "customers.csv"
    path.write_text(CSV_HEADER + "".join(f"{line}\n" for line in lines), encoding="utf-8")
    return folder


def test_csv_source_satisfies_the_protocol(tmp_path):
    assert isinstance(CsvSource(tmp_path), Source)


def test_csv_source_parses_contract_types_and_filters_on_the_watermark(tmp_path):
    folder = write_customers_csv(
        tmp_path,
        "2,Sipho,Dlamini,s@example.com,Durban,ZA,consumer,2026-01-01,2026-03-01T10:00:00,,gold",
        "1,Thandi,Nkosi,t@example.com,Durban,ZA,consumer,2026-01-01,2026-02-01T10:00:00,,",
    )
    adapter = CsvSource(folder)
    contract = load_contract("customers")

    rows = adapter.read_since(contract, None)
    assert [r["customer_id"] for r in rows] == [1, 2]  # ordered by updated_at
    assert rows[0]["updated_at"] == datetime(2026, 2, 1, 10)
    assert rows[0]["deleted_at"] is None
    assert "loyalty_tier" not in rows[0]  # only contracted columns are read
    assert contract.validate(rows) == (rows, [])

    changed = adapter.read_since(contract, datetime(2026, 3, 1, 10))
    assert [r["customer_id"] for r in changed] == [2]
    assert adapter.column_names("customers") >= {"email", "loyalty_tier"}


def test_csv_source_hands_unparseable_cells_to_the_contract(tmp_path):
    folder = write_customers_csv(
        tmp_path,
        "abc,Thandi,Nkosi,t@example.com,Durban,ZA,consumer,2026-01-01,2026-02-01T10:00:00,,",
    )
    rows = CsvSource(folder).read_since(load_contract("customers"), None)
    _, quarantined = load_contract("customers").validate(rows)
    assert "expected integer" in quarantined[0]["reasons"][0]

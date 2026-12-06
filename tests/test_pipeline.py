"""Behaviour of the incremental load: CDC, idempotency, atomicity, quarantine, drift."""

from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, func, insert, select, text, update

from retail_elt import TABLES, source_db
from retail_elt.contracts import SchemaDriftError, load_contract
from retail_elt.pipeline import run_table

NOW = datetime(2026, 11, 1, 9, 0)


def load_all(source, warehouse, **kwargs):
    return {t: run_table(t, source, warehouse, **kwargs) for t in TABLES}


def raw_count(warehouse, table, where="TRUE"):
    return warehouse.conn.execute(f"SELECT count(*) FROM raw.{table} WHERE {where}").fetchone()[0]


def source_count(source, table):
    with source.connect() as conn:
        return conn.execute(
            select(func.count()).select_from(source_db.metadata.tables[table])
        ).scalar()


def test_initial_load_copies_everything_and_sets_watermarks(source, warehouse):
    results = load_all(source, warehouse)
    for table, result in results.items():
        assert result.watermark_before is None
        assert result.loaded == source_count(source, table) == raw_count(warehouse, table)
        with source.connect() as conn:
            max_ts = conn.execute(
                select(func.max(source_db.metadata.tables[table].c.updated_at))
            ).scalar()
        assert warehouse.get_watermark(table) == max_ts


def test_rerun_without_changes_is_a_no_op(source, warehouse):
    load_all(source, warehouse)
    before = {t: raw_count(warehouse, t) for t in TABLES}
    watermarks = {t: warehouse.get_watermark(t) for t in TABLES}
    load_all(source, warehouse)
    assert {t: raw_count(warehouse, t) for t in TABLES} == before
    assert {t: warehouse.get_watermark(t) for t in TABLES} == watermarks


def test_incremental_load_picks_up_only_changes(source, warehouse):
    first = load_all(source, warehouse)
    source_db.simulate_changes(source, now=NOW, rng_seed=1)
    second = load_all(source, warehouse)

    # Only changed rows (+ rows sitting exactly on the old watermark) are re-read.
    assert second["customers"].extracted < first["customers"].extracted
    assert warehouse.get_watermark("customers") == NOW
    for table in TABLES:
        assert raw_count(warehouse, table) == source_count(source, table)


def test_soft_deletes_are_flagged_not_removed(source, warehouse):
    load_all(source, warehouse)
    source_db.simulate_changes(source, now=NOW, rng_seed=2)
    load_all(source, warehouse)
    assert raw_count(warehouse, "customers", "is_deleted") == 1
    assert raw_count(warehouse, "products", "is_deleted") == 1


def test_bad_rows_are_quarantined_once_and_do_not_block_the_feed(source, warehouse):
    load_all(source, warehouse)
    source_db.simulate_changes(source, now=NOW, rng_seed=3, bad_row=True)
    result = run_table("customers", source, warehouse)
    run_table("customers", source, warehouse)  # inclusive watermark re-reads the bad row

    assert result.quarantined == 1
    rows = warehouse.conn.execute("SELECT record, reasons FROM quarantine.customers").fetchall()
    assert len(rows) == 1 and "not-an-email" in rows[0][0]
    assert raw_count(warehouse, "customers", "email = 'not-an-email'") == 0
    assert warehouse.get_watermark("customers") == NOW  # feed still advanced


def test_late_commit_on_the_watermark_is_not_lost(source, warehouse):
    """A row committed after the load but stamped with the watermark time must still arrive."""
    load_all(source, warehouse)
    wm = warehouse.get_watermark("customers")
    late = {**source_db._customer(__import__("random").Random(0), 9999, wm)}
    with source.begin() as conn:
        conn.execute(insert(source_db.customers), [late])
    run_table("customers", source, warehouse)
    assert raw_count(warehouse, "customers", "customer_id = 9999") == 1


def test_lookback_window_catches_rows_stamped_before_the_watermark(source, warehouse):
    load_all(source, warehouse)
    wm = warehouse.get_watermark("customers")
    late = source_db._customer(__import__("random").Random(1), 9998, wm - timedelta(seconds=30))
    with source.begin() as conn:
        conn.execute(insert(source_db.customers), [late])

    run_table("customers", source, warehouse)  # no lookback: missed
    assert raw_count(warehouse, "customers", "customer_id = 9998") == 0
    run_table("customers", source, warehouse, lookback_seconds=60)
    assert raw_count(warehouse, "customers", "customer_id = 9998") == 1


def test_an_older_version_never_overwrites_a_newer_one(source, warehouse):
    load_all(source, warehouse)
    contract = load_contract("customers")
    current = warehouse.conn.execute("SELECT * FROM raw.customers WHERE customer_id = 1").fetchone()
    stale = dict(zip([d[0] for d in warehouse.conn.description], current, strict=True))
    stale = {k: stale[k] for k in contract.column_names}
    stale.update(city="Stale City", updated_at=stale["updated_at"] - timedelta(days=1))
    warehouse.apply_batch(
        contract,
        [stale],
        [],
        batch_id="replay",
        started_at=NOW,
        watermark_before=None,
        watermark_after=None,
        extracted=1,
        extra_columns=[],
    )
    city = warehouse.conn.execute(
        "SELECT city FROM raw.customers WHERE customer_id = 1"
    ).fetchone()[0]
    assert city != "Stale City"


def test_failed_batch_rolls_back_rows_and_watermark(source, warehouse):
    load_all(source, warehouse)
    wm_before = warehouse.get_watermark("customers")
    rows_before = raw_count(warehouse, "customers")
    contract = load_contract("customers")
    poison = {c: None for c in contract.column_names} | {"customer_id": "not-a-number"}

    with pytest.raises(Exception):  # noqa: B017 - any DuckDB conversion error
        warehouse.apply_batch(
            contract,
            [poison],
            [],
            batch_id="poison",
            started_at=NOW,
            watermark_before=wm_before,
            watermark_after=NOW,
            extracted=1,
            extra_columns=[],
        )
    assert warehouse.get_watermark("customers") == wm_before
    assert raw_count(warehouse, "customers") == rows_before
    assert (
        warehouse.conn.execute(
            "SELECT count(*) FROM meta.load_log WHERE batch_id = 'poison'"
        ).fetchone()[0]
        == 0
    )


def test_schema_drift_stops_the_load(tmp_path, warehouse):
    engine = create_engine(f"sqlite:///{tmp_path / 'drift.db'}")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, first_name TEXT, "
                "updated_at TIMESTAMP)"
            )
        )
    with pytest.raises(SchemaDriftError):
        run_table("customers", engine, warehouse)
    assert warehouse.get_watermark("customers") is None


def test_status_change_on_an_order_is_captured(source, warehouse):
    load_all(source, warehouse)
    with source.begin() as conn:
        conn.execute(
            update(source_db.orders)
            .where(source_db.orders.c.order_id == 1)
            .values(status="cancelled", updated_at=NOW)
        )
    run_table("orders", source, warehouse)
    status = warehouse.conn.execute("SELECT status FROM raw.orders WHERE order_id = 1").fetchone()[
        0
    ]
    assert status == "cancelled"

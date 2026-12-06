"""Incremental, watermark-based extraction (query-based CDC) from the source database."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import Boolean, DateTime, Engine, Integer, Numeric, String, bindparam, inspect, text

from retail_elt.contracts import Contract

# Contract types -> SQLAlchemy result types, so every driver (Postgres, SQLite) returns the
# same Python types (datetime, Decimal, ...) for the contract to validate.
RESULT_TYPES = {
    "integer": Integer(),
    "string": String(),
    "decimal": Numeric(12, 2, asdecimal=True),
    "timestamp": DateTime(),
    "boolean": Boolean(),
}


@dataclass(frozen=True)
class Extracted:
    rows: list[dict[str, Any]]
    extra_source_columns: list[str]
    since: datetime | None


def extract_incremental(
    engine: Engine, contract: Contract, watermark: datetime | None, lookback_seconds: int = 0
) -> Extracted:
    """Read every row changed at or after the stored watermark.

    The comparison is inclusive (``>=``) and can reach back ``lookback_seconds`` further. Both
    deliberately re-read some rows: a transaction that commits late can carry an ``updated_at``
    equal to (or just before) the last watermark, and a strict ``>`` would skip it forever.
    Re-reading is safe because the load is an idempotent upsert keyed on the primary key.
    """
    source_columns = {c["name"] for c in inspect(engine).get_columns(contract.table)}
    extras = contract.check_schema(source_columns)

    since = None
    if watermark is not None:
        since = watermark - timedelta(seconds=lookback_seconds)

    columns = ", ".join(f'"{c}"' for c in contract.column_names)
    wm = f'"{contract.watermark_column}"'
    sql = f'SELECT {columns} FROM "{contract.table}"'
    params: dict[str, Any] = {}
    if since is not None:
        sql += f" WHERE {wm} >= :since"
        params["since"] = since
    sql += f" ORDER BY {wm}"

    statement = text(sql).columns(**{c.name: RESULT_TYPES[c.type] for c in contract.columns})
    if params:
        statement = statement.bindparams(bindparam("since"))
    with engine.connect() as conn:
        rows = [dict(r) for r in conn.execute(statement, params).mappings()]
    return Extracted(rows=rows, extra_source_columns=extras, since=since)

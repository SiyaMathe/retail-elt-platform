"""A relational source reached through SQLAlchemy (Postgres in production, SQLite in tests)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import Boolean, DateTime, Engine, Integer, Numeric, String, bindparam, inspect, text
from sqlalchemy.types import TypeEngine

from retail_elt.contracts import Contract
from retail_elt.ports import Row

# Contract types -> SQLAlchemy result types, so every driver (Postgres, SQLite) returns the
# same Python types (datetime, Decimal, ...) for the contract to validate.
RESULT_TYPES: dict[str, TypeEngine[Any]] = {
    "integer": Integer(),
    "string": String(),
    "decimal": Numeric(12, 2, asdecimal=True),
    "timestamp": DateTime(),
    "boolean": Boolean(),
}


class SqlSource:
    """Query-based CDC: ``SELECT ... WHERE updated_at >= :since ORDER BY updated_at``."""

    def __init__(self, engine: Engine, *, owns_engine: bool = False) -> None:
        self.engine = engine
        self._owns_engine = owns_engine

    @classmethod
    def from_url(cls, url: str) -> SqlSource:
        from sqlalchemy import create_engine

        return cls(create_engine(url), owns_engine=True)

    def column_names(self, table: str) -> set[str]:
        return {c["name"] for c in inspect(self.engine).get_columns(table)}

    def read_since(self, contract: Contract, since: datetime | None) -> list[Row]:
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
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(statement, params).mappings()]

    def close(self) -> None:
        """Dispose the engine only if this source created it."""
        if self._owns_engine:
            self.engine.dispose()

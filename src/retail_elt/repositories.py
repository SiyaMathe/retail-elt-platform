"""Repositories over the warehouse's ``meta`` and ``quarantine`` schemas.

Each repository owns the SQL for one kind of bookkeeping record, so the rest of the code asks
"what is the watermark for orders?" instead of writing ``SELECT ... FROM meta.watermarks``.
They share the caller's DuckDB connection and never commit on their own: the warehouse wraps
their writes in the batch transaction, which keeps every load all-or-nothing.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import astuple, dataclass
from datetime import datetime
from typing import Any

import duckdb

from retail_elt.contracts import Contract


class WatermarkRepository:
    """The high-water mark of the CDC column already loaded, per source table."""

    DDL = """
        CREATE SCHEMA IF NOT EXISTS meta;
        CREATE TABLE IF NOT EXISTS meta.watermarks (
            table_name VARCHAR PRIMARY KEY,
            watermark  TIMESTAMP NOT NULL,
            updated_at TIMESTAMP NOT NULL
        );
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self.conn.execute(self.DDL)

    def get(self, table: str) -> datetime | None:
        row = self.conn.execute(
            "SELECT watermark FROM meta.watermarks WHERE table_name = ?", [table]
        ).fetchone()
        return row[0] if row else None

    def all(self) -> list[tuple[str, datetime]]:
        return [
            (name, wm)
            for name, wm in self.conn.execute(
                "SELECT table_name, watermark FROM meta.watermarks ORDER BY table_name"
            ).fetchall()
        ]

    def set(self, table: str, watermark: datetime, now: datetime) -> None:
        self.conn.execute(
            """
            INSERT INTO meta.watermarks VALUES (?, ?, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                watermark = excluded.watermark, updated_at = excluded.updated_at
            """,
            [table, watermark, now],
        )


@dataclass(frozen=True)
class LoadLogEntry:
    """One row of ``meta.load_log``: the audit record of a batch."""

    batch_id: str
    table_name: str
    started_at: datetime
    finished_at: datetime
    extracted_rows: int
    loaded_rows: int
    quarantined_rows: int
    watermark_before: datetime | None
    watermark_after: datetime | None
    extra_columns: str | None


class LoadLogRepository:
    """Append-only audit trail: one entry per committed batch."""

    DDL = """
        CREATE SCHEMA IF NOT EXISTS meta;
        CREATE TABLE IF NOT EXISTS meta.load_log (
            batch_id         VARCHAR PRIMARY KEY,
            table_name       VARCHAR NOT NULL,
            started_at       TIMESTAMP NOT NULL,
            finished_at      TIMESTAMP NOT NULL,
            extracted_rows   INTEGER NOT NULL,
            loaded_rows      INTEGER NOT NULL,
            quarantined_rows INTEGER NOT NULL,
            watermark_before TIMESTAMP,
            watermark_after  TIMESTAMP,
            extra_columns    VARCHAR
        );
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self.conn.execute(self.DDL)

    def add(self, entry: LoadLogEntry) -> None:
        self.conn.execute(
            "INSERT INTO meta.load_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            list(astuple(entry)),
        )

    def for_table(self, table: str) -> list[LoadLogEntry]:
        rows = self.conn.execute(
            "SELECT * FROM meta.load_log WHERE table_name = ? ORDER BY started_at, batch_id",
            [table],
        ).fetchall()
        return [LoadLogEntry(*row) for row in rows]

    def get(self, batch_id: str) -> LoadLogEntry | None:
        row = self.conn.execute(
            "SELECT * FROM meta.load_log WHERE batch_id = ?", [batch_id]
        ).fetchone()
        return LoadLogEntry(*row) if row else None


def _json_default(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


class QuarantineRepository:
    """Rows that broke their contract, parked per table with the reasons, for review.

    An entry is keyed on primary key + watermark value, so re-reading the same bad version
    (inclusive watermark, retries) never duplicates it, while a fixed-then-broken-again row
    is recorded as a new entry.
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn
        self.conn.execute("CREATE SCHEMA IF NOT EXISTS quarantine")

    def ensure_table(self, table: str) -> None:
        self.conn.execute(f"""
            CREATE TABLE IF NOT EXISTS quarantine."{table}" (
                _record_key     VARCHAR NOT NULL,
                _batch_id       VARCHAR NOT NULL,
                record          JSON NOT NULL,
                reasons         VARCHAR[] NOT NULL,
                _quarantined_at TIMESTAMP NOT NULL
            )""")

    @staticmethod
    def record_key(contract: Contract, row: Mapping[str, Any]) -> str:
        parts = [row.get(c) for c in (*contract.primary_key, contract.watermark_column)]
        return json.dumps(parts, default=_json_default)

    def add(
        self,
        contract: Contract,
        entries: Sequence[tuple[Mapping[str, Any], list[str]]],
        *,
        batch_id: str,
        now: datetime,
    ) -> None:
        """Park ``(row, reasons)`` pairs; already-parked versions are skipped."""
        if not entries:
            return
        table = contract.table
        self.ensure_table(table)
        self.conn.executemany(
            f'''INSERT INTO quarantine."{table}"
                SELECT ?, ?, ?, ?, ?
                WHERE NOT EXISTS (
                    SELECT 1 FROM quarantine."{table}" WHERE _record_key = ?)''',
            [
                [key, batch_id, json.dumps(row, default=_json_default), reasons, now, key]
                for row, reasons in entries
                for key in [self.record_key(contract, row)]
            ],
        )

    def count(self, table: str) -> int:
        self.ensure_table(table)
        row = self.conn.execute(f'SELECT count(*) FROM quarantine."{table}"').fetchone()
        return int(row[0]) if row else 0

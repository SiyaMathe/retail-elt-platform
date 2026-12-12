"""Repositories over the warehouse's ``meta`` and ``quarantine`` schemas.

Each repository owns the SQL for one kind of bookkeeping record, so the rest of the code asks
"what is the watermark for orders?" instead of writing ``SELECT ... FROM meta.watermarks``.
They share the caller's DuckDB connection and never commit on their own: the warehouse wraps
their writes in the batch transaction, which keeps every load all-or-nothing.
"""

from __future__ import annotations

from datetime import datetime

import duckdb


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

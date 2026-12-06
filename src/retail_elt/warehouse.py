"""The DuckDB warehouse: raw tables, watermarks, quarantine and the load log.

Each batch is applied in ONE transaction: upsert into ``raw``, write quarantined rows, advance
the watermark, and log the run. If anything fails, nothing moves - so a retried task re-reads
the same window and produces the same result (idempotency).
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from retail_elt.config import utcnow
from retail_elt.contracts import Contract

META_DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE TABLE IF NOT EXISTS meta.watermarks (
    table_name VARCHAR PRIMARY KEY,
    watermark  TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);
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


def _json_default(value: Any) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


class Warehouse:
    def __init__(self, path: Path | str):
        path = Path(path)
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = duckdb.connect(str(path))
        self.conn.execute(META_DDL)

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> Warehouse:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- structure -------------------------------------------------------------------------
    def ensure_tables(self, contract: Contract) -> None:
        cols = ",\n    ".join(f'"{c.name}" {c.duckdb_type}' for c in contract.columns)
        pk = ", ".join(f'"{c}"' for c in contract.primary_key)
        self.conn.execute(f"""
            CREATE TABLE IF NOT EXISTS raw."{contract.table}" (
                {cols},
                is_deleted BOOLEAN NOT NULL,
                _batch_id  VARCHAR NOT NULL,
                _loaded_at TIMESTAMP NOT NULL,
                PRIMARY KEY ({pk})
            )""")
        self.conn.execute(f"""
            CREATE TABLE IF NOT EXISTS quarantine."{contract.table}" (
                _record_key     VARCHAR NOT NULL,
                _batch_id       VARCHAR NOT NULL,
                record          JSON NOT NULL,
                reasons         VARCHAR[] NOT NULL,
                _quarantined_at TIMESTAMP NOT NULL
            )""")

    # -- watermarks ------------------------------------------------------------------------
    def get_watermark(self, table: str) -> datetime | None:
        row = self.conn.execute(
            "SELECT watermark FROM meta.watermarks WHERE table_name = ?", [table]
        ).fetchone()
        return row[0] if row else None

    def watermarks(self) -> list[tuple[str, datetime]]:
        return self.conn.execute(
            "SELECT table_name, watermark FROM meta.watermarks ORDER BY table_name"
        ).fetchall()

    @staticmethod
    def _record_key(contract: Contract, row: dict) -> str:
        parts = [row.get(c) for c in (*contract.primary_key, contract.watermark_column)]
        return json.dumps(parts, default=_json_default)

    # -- the atomic batch ------------------------------------------------------------------
    def apply_batch(
        self,
        contract: Contract,
        rows: list[dict],
        quarantined: list[dict],
        *,
        batch_id: str,
        started_at: datetime,
        watermark_before: datetime | None,
        watermark_after: datetime | None,
        extracted: int,
        extra_columns: list[str],
    ) -> int:
        """Upsert valid rows, quarantine the rest and advance the watermark - all or nothing."""
        self.ensure_tables(contract)
        table, names = contract.table, contract.column_names
        quoted = [f'"{c}"' for c in names]
        pk = ", ".join(f'"{c}"' for c in contract.primary_key)
        wm = f'"{contract.watermark_column}"'
        now = utcnow()
        soft = contract.soft_delete_column

        self.conn.execute("BEGIN TRANSACTION")
        try:
            loaded = 0
            if rows:
                types = ", ".join(f'"{c.name}" {c.duckdb_type}' for c in contract.columns)
                self.conn.execute(f"CREATE OR REPLACE TEMP TABLE _stage ({types})")
                placeholders = ", ".join("?" for _ in names)
                self.conn.executemany(
                    f"INSERT INTO _stage VALUES ({placeholders})",
                    [[r[c] for c in names] for r in rows],
                )
                # One row per key: the latest change wins if the window held several versions.
                deleted_expr = f'"{soft}" IS NOT NULL' if soft else "FALSE"
                updates = ", ".join(
                    f"{q} = excluded.{q}"
                    for c, q in zip(names, quoted, strict=True)
                    if c not in contract.primary_key
                )
                self.conn.execute(
                    f"""
                    INSERT INTO raw."{table}" ({", ".join(quoted)}, is_deleted, _batch_id,
                                               _loaded_at)
                    SELECT {", ".join(quoted)}, {deleted_expr}, ?, ?
                    FROM _stage
                    QUALIFY row_number() OVER (PARTITION BY {pk} ORDER BY {wm} DESC) = 1
                    ON CONFLICT ({pk}) DO UPDATE SET
                        {updates},
                        is_deleted = excluded.is_deleted,
                        _batch_id = excluded._batch_id,
                        _loaded_at = excluded._loaded_at
                    WHERE excluded.{wm} >= raw."{table}".{wm}
                """,
                    [batch_id, now],
                )
                loaded = self.conn.execute(
                    "SELECT count(*) FROM (SELECT DISTINCT " + pk + " FROM _stage)"
                ).fetchone()[0]
                self.conn.execute("DROP TABLE _stage")

            if quarantined:
                # Keyed on primary key + watermark value, so re-reading the same bad version
                # (inclusive watermark, retries) never duplicates a quarantine entry.
                self.conn.executemany(
                    f'''INSERT INTO quarantine."{table}"
                        SELECT ?, ?, ?, ?, ?
                        WHERE NOT EXISTS (
                            SELECT 1 FROM quarantine."{table}" WHERE _record_key = ?)''',
                    [
                        [
                            key,
                            batch_id,
                            json.dumps(q["row"], default=_json_default),
                            q["reasons"],
                            now,
                            key,
                        ]
                        for q in quarantined
                        for key in [self._record_key(contract, q["row"])]
                    ],
                )

            if watermark_after is not None:
                self.conn.execute(
                    """
                    INSERT INTO meta.watermarks VALUES (?, ?, ?)
                    ON CONFLICT (table_name) DO UPDATE SET
                        watermark = excluded.watermark, updated_at = excluded.updated_at
                """,
                    [table, watermark_after, now],
                )

            self.conn.execute(
                "INSERT INTO meta.load_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    batch_id,
                    table,
                    started_at,
                    now,
                    extracted,
                    loaded,
                    len(quarantined),
                    watermark_before,
                    watermark_after,
                    ",".join(extra_columns) or None,
                ],
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return loaded

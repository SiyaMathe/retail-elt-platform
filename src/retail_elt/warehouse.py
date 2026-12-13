"""The DuckDB warehouse: raw tables, watermarks, quarantine and the load log.

Each batch is applied in ONE transaction: upsert into ``raw``, write quarantined rows, advance
the watermark, and log the run. If anything fails, nothing moves - so a retried task re-reads
the same window and produces the same result (idempotency).
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from retail_elt.config import utcnow
from retail_elt.contracts import Contract
from retail_elt.ports import Batch, QuarantinedRow, Row
from retail_elt.repositories import (
    LoadLogEntry,
    LoadLogRepository,
    QuarantineRepository,
    WatermarkRepository,
)

META_DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
"""


class Warehouse:
    """The DuckDB :class:`~retail_elt.ports.Sink`: ``raw``, ``quarantine`` and ``meta`` schemas.

    Bookkeeping SQL lives in the repositories; this class owns the transaction and the upsert.
    """

    def __init__(self, path: Path | str):
        path = Path(path)
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = duckdb.connect(str(path))
        self.conn.execute(META_DDL)
        self.watermark_repo = WatermarkRepository(self.conn)
        self.load_log = LoadLogRepository(self.conn)
        self.quarantine = QuarantineRepository(self.conn)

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
        self.quarantine.ensure_table(contract.table)

    # -- watermarks ------------------------------------------------------------------------
    def get_watermark(self, table: str) -> datetime | None:
        return self.watermark_repo.get(table)

    def watermarks(self) -> list[tuple[str, datetime]]:
        return self.watermark_repo.all()

    # -- the atomic batch ------------------------------------------------------------------
    def write(self, batch: Batch) -> int:
        """Upsert valid rows, quarantine the rest and advance the watermark - all or nothing."""
        contract = batch.contract
        self.ensure_tables(contract)
        now = utcnow()

        self.conn.execute("BEGIN TRANSACTION")
        try:
            loaded = self._upsert(contract, batch.rows, batch.batch_id, now)
            self.quarantine.add(
                contract,
                [(q.row, q.reasons) for q in batch.quarantined],
                batch_id=batch.batch_id,
                now=now,
            )
            if batch.watermark_after is not None:
                self.watermark_repo.set(batch.table, batch.watermark_after, now)
            self.load_log.add(
                LoadLogEntry(
                    batch_id=batch.batch_id,
                    table_name=batch.table,
                    started_at=batch.started_at,
                    finished_at=now,
                    extracted_rows=batch.extracted,
                    loaded_rows=loaded,
                    quarantined_rows=len(batch.quarantined),
                    watermark_before=batch.watermark_before,
                    watermark_after=batch.watermark_after,
                    extra_columns=",".join(batch.extra_columns) or None,
                )
            )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise
        return loaded

    def _upsert(self, contract: Contract, rows: list[Row], batch_id: str, now: datetime) -> int:
        """Merge rows into ``raw.<table>``; an older version never overwrites a newer one."""
        if not rows:
            return 0
        table, names = contract.table, contract.column_names
        quoted = [f'"{c}"' for c in names]
        pk = ", ".join(f'"{c}"' for c in contract.primary_key)
        wm = f'"{contract.watermark_column}"'
        soft = contract.soft_delete_column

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
            INSERT INTO raw."{table}" ({", ".join(quoted)}, is_deleted, _batch_id, _loaded_at)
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
        counted = self.conn.execute(f"SELECT count(*) FROM (SELECT DISTINCT {pk} FROM _stage)")
        loaded = counted.fetchone()
        self.conn.execute("DROP TABLE _stage")
        return int(loaded[0]) if loaded else 0

    def apply_batch(
        self,
        contract: Contract,
        rows: list[Row],
        quarantined: list[dict[str, Any]],
        *,
        batch_id: str,
        started_at: datetime,
        watermark_before: datetime | None,
        watermark_after: datetime | None,
        extracted: int,
        extra_columns: list[str],
    ) -> int:
        """Keyword-argument form of :meth:`write`; quarantined rows as ``{row, reasons}``."""
        return self.write(
            Batch(
                contract=contract,
                rows=rows,
                quarantined=[QuarantinedRow(q["row"], q["reasons"]) for q in quarantined],
                batch_id=batch_id,
                started_at=started_at,
                watermark_before=watermark_before,
                watermark_after=watermark_after,
                extracted=extracted,
                extra_columns=extra_columns,
            )
        )


DuckDBSink = Warehouse
"""The name this class goes by as an implementation of :class:`retail_elt.ports.Sink`."""

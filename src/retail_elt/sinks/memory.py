"""A sink that keeps everything in Python dictionaries.

Used for dry runs (validate a whole source against its contracts without touching the
warehouse) and as a fast, dependency-free sink in tests. It follows the same rules as the
DuckDB sink: latest version per key, older versions never overwrite newer ones, quarantine
entries are de-duplicated, and a batch is applied all-or-nothing.
"""

from __future__ import annotations

import copy
from datetime import datetime
from typing import Any

from retail_elt.config import utcnow
from retail_elt.contracts import Contract
from retail_elt.ports import Batch, Row
from retail_elt.repositories import LoadLogEntry, QuarantineRepository

Key = tuple[Any, ...]


class InMemorySink:
    def __init__(self) -> None:
        self.tables: dict[str, dict[Key, Row]] = {}
        self.watermarks: dict[str, datetime] = {}
        self.quarantine: dict[str, dict[str, tuple[Row, list[str]]]] = {}
        self.load_log: list[LoadLogEntry] = []

    def get_watermark(self, table: str) -> datetime | None:
        return self.watermarks.get(table)

    def rows(self, table: str) -> list[Row]:
        return list(self.tables.get(table, {}).values())

    def write(self, batch: Batch) -> int:
        contract, now = batch.contract, utcnow()
        table = dict(self.tables.get(batch.table, {}))  # copy: commit by swapping at the end
        parked = dict(self.quarantine.get(batch.table, {}))

        keys = set()
        for row in batch.rows:
            key = tuple(row[c] for c in contract.primary_key)
            keys.add(key)
            current = table.get(key)
            if current is None or self._is_newer(contract, row, current):
                table[key] = {**copy.deepcopy(row), "is_deleted": self._is_deleted(contract, row)}

        for q in batch.quarantined:
            parked.setdefault(QuarantineRepository.record_key(contract, q.row), (q.row, q.reasons))

        self.tables[batch.table] = table
        self.quarantine[batch.table] = parked
        if batch.watermark_after is not None:
            self.watermarks[batch.table] = batch.watermark_after
        self.load_log.append(
            LoadLogEntry(
                batch_id=batch.batch_id,
                table_name=batch.table,
                started_at=batch.started_at,
                finished_at=now,
                extracted_rows=batch.extracted,
                loaded_rows=len(keys),
                quarantined_rows=len(batch.quarantined),
                watermark_before=batch.watermark_before,
                watermark_after=batch.watermark_after,
                extra_columns=",".join(batch.extra_columns) or None,
            )
        )
        return len(keys)

    @staticmethod
    def _is_newer(contract: Contract, row: Row, current: Row) -> bool:
        wm = contract.watermark_column
        return bool(row[wm] >= current[wm])

    @staticmethod
    def _is_deleted(contract: Contract, row: Row) -> bool:
        soft = contract.soft_delete_column
        return soft is not None and row.get(soft) is not None

    def close(self) -> None:
        """Nothing to release."""

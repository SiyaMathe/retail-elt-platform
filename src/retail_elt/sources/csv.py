"""A folder of CSV drops (``<table>.csv``), e.g. a partner's nightly export or a backfill.

Values are parsed into the Python types the contract declares, so the same contract checks
apply as for the database source. Empty cells are NULL.
"""

from __future__ import annotations

import csv
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from retail_elt.contracts import Contract
from retail_elt.ports import Row


def _parse_bool(value: str) -> bool | str:
    lowered = value.strip().lower()
    if lowered in {"true", "t", "1", "yes"}:
        return True
    if lowered in {"false", "f", "0", "no"}:
        return False
    return value  # left as text: the contract will quarantine it


def _lenient(parse: Callable[[str], Any]) -> Callable[[str], Any]:
    """Return the raw text when it does not parse, so a bad cell is quarantined, not fatal."""

    def wrapper(value: str) -> Any:
        try:
            return parse(value)
        except (ValueError, ArithmeticError):
            return value

    return wrapper


PARSERS: dict[str, Callable[[str], Any]] = {
    "integer": _lenient(int),
    "string": str,
    "decimal": _lenient(Decimal),
    "timestamp": _lenient(datetime.fromisoformat),
    "boolean": _parse_bool,
}


class CsvSource:
    """Reads ``<folder>/<table>.csv`` with a header row."""

    def __init__(self, folder: Path | str) -> None:
        self.folder = Path(folder)

    def _path(self, table: str) -> Path:
        return self.folder / f"{table}.csv"

    def column_names(self, table: str) -> set[str]:
        with self._path(table).open(newline="", encoding="utf-8") as fh:
            return set(next(csv.reader(fh), []))

    def read_since(self, contract: Contract, since: datetime | None) -> list[Row]:
        parsers = {c.name: PARSERS[c.type] for c in contract.columns}
        wm = contract.watermark_column
        rows: list[Row] = []
        with self._path(contract.table).open(newline="", encoding="utf-8") as fh:
            for raw in csv.DictReader(fh):
                row = {
                    name: (parse(raw[name]) if raw.get(name) not in (None, "") else None)
                    for name, parse in parsers.items()
                }
                stamp = row[wm]
                if since is not None and not (isinstance(stamp, datetime) and stamp >= since):
                    continue
                rows.append(row)
        # Unparseable watermarks sort first; they are quarantined by the contract anyway.
        rows.sort(key=lambda r: r[wm] if isinstance(r[wm], datetime) else datetime.min)
        return rows

    def close(self) -> None:
        """Nothing to release: files are opened per read."""

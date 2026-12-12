"""Incremental, watermark-based extraction (query-based CDC) from any :class:`Source`."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy import Engine

from retail_elt.contracts import Contract
from retail_elt.ports import Row, Source
from retail_elt.sources.sql import RESULT_TYPES, SqlSource

__all__ = ["RESULT_TYPES", "Extracted", "extract", "extract_incremental"]


@dataclass(frozen=True)
class Extracted:
    rows: list[Row]
    extra_source_columns: list[str]
    since: datetime | None


def extract(
    source: Source, contract: Contract, watermark: datetime | None, lookback_seconds: int = 0
) -> Extracted:
    """Read every row changed at or after the stored watermark.

    The comparison is inclusive (``>=``) and can reach back ``lookback_seconds`` further. Both
    deliberately re-read some rows: a transaction that commits late can carry an ``updated_at``
    equal to (or just before) the last watermark, and a strict ``>`` would skip it forever.
    Re-reading is safe because the load is an idempotent upsert keyed on the primary key.
    """
    extras = contract.check_schema(source.column_names(contract.table))
    since = None
    if watermark is not None:
        since = watermark - timedelta(seconds=lookback_seconds)
    return Extracted(
        rows=source.read_since(contract, since), extra_source_columns=extras, since=since
    )


def extract_incremental(
    engine: Engine, contract: Contract, watermark: datetime | None, lookback_seconds: int = 0
) -> Extracted:
    """Backwards-compatible entry point: :func:`extract` from a SQLAlchemy engine."""
    return extract(SqlSource(engine), contract, watermark, lookback_seconds)

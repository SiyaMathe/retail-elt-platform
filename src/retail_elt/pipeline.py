"""Extract -> validate -> load for one table, or all of them."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Engine

from retail_elt import TABLES
from retail_elt.config import Settings, utcnow
from retail_elt.contracts import load_contract
from retail_elt.extract import extract
from retail_elt.factories import make_sink, make_source
from retail_elt.ports import Batch, QuarantinedRow, Row, Sink, Source
from retail_elt.sources import SqlSource

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class LoadResult:
    table: str
    batch_id: str
    extracted: int
    loaded: int
    quarantined: int
    watermark_before: datetime | None
    watermark_after: datetime | None

    def as_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for key in ("watermark_before", "watermark_after"):
            data[key] = data[key].isoformat() if data[key] else None
        return data


class IncrementalLoader:
    """Extract -> validate -> load, written only against the Source and Sink protocols.

    The loader never knows whether rows come from Postgres or CSV, or go to DuckDB or memory:
    the adapters are injected. Swapping or adding a system needs no change here.
    """

    def __init__(self, source: Source, sink: Sink, lookback_seconds: int = 0) -> None:
        self.source = source
        self.sink = sink
        self.lookback_seconds = lookback_seconds

    def run(self, table: str) -> LoadResult:
        contract = load_contract(table)
        started = utcnow()
        batch_id = f"{table}-{started:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

        before = self.sink.get_watermark(table)
        extracted = extract(self.source, contract, before, self.lookback_seconds)
        if extracted.extra_source_columns:
            log.warning(
                "%s: source has uncontracted columns %s (ignored)",
                table,
                extracted.extra_source_columns,
            )

        valid, quarantined = contract.validate(extracted.rows)
        after = self._next_watermark(contract.watermark_column, extracted.rows, before)

        loaded = self.sink.write(
            Batch(
                contract=contract,
                rows=valid,
                quarantined=[QuarantinedRow(q["row"], q["reasons"]) for q in quarantined],
                batch_id=batch_id,
                started_at=started,
                watermark_before=before,
                watermark_after=after,
                extracted=len(extracted.rows),
                extra_columns=extracted.extra_source_columns,
            )
        )

        result = LoadResult(
            table, batch_id, len(extracted.rows), loaded, len(quarantined), before, after
        )
        log.info("loaded %s", result.as_dict())
        return result

    def run_many(self, tables: Iterable[str]) -> list[LoadResult]:
        return [self.run(t) for t in tables]

    @staticmethod
    def _next_watermark(column: str, rows: list[Row], before: datetime | None) -> datetime | None:
        """Advance past every row *seen*, quarantined ones included.

        A bad row is parked for review instead of blocking the feed, and is picked up again
        once fixed at source (fixing it bumps its updated_at). The watermark never moves
        backwards.
        """
        seen = [r[column] for r in rows if isinstance(r.get(column), datetime)]
        return max([*seen, *([before] if before else [])], default=None)


def run_table(
    table: str, engine: Engine | Source, warehouse: Sink, lookback_seconds: int = 0
) -> LoadResult:
    """Load one table. Accepts a SQLAlchemy engine for backwards compatibility."""
    source = SqlSource(engine) if isinstance(engine, Engine) else engine
    return IncrementalLoader(source, warehouse, lookback_seconds).run(table)


def run_all(
    settings: Settings | None = None,
    tables: Iterable[str] = TABLES,
    *,
    source_url: str | None = None,
    sink: str | None = None,
) -> list[LoadResult]:
    """Load ``tables`` from the configured source into the configured sink.

    ``source_url`` and ``sink`` override ``SOURCE_DB_URL`` and ``WAREHOUSE_SINK``.
    """
    settings = settings or Settings.from_env()
    source = make_source(source_url or settings.source_db_url)
    try:
        target = make_sink(settings, sink)
        try:
            return IncrementalLoader(source, target, settings.lookback_seconds).run_many(tables)
        finally:
            target.close()
    finally:
        source.close()

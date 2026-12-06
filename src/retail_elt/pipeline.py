"""Extract -> validate -> load for one table, or all of them."""

from __future__ import annotations

import logging
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime

from sqlalchemy import Engine, create_engine

from retail_elt import TABLES
from retail_elt.config import Settings, utcnow
from retail_elt.contracts import load_contract
from retail_elt.extract import extract_incremental
from retail_elt.warehouse import Warehouse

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

    def as_dict(self) -> dict:
        data = asdict(self)
        for key in ("watermark_before", "watermark_after"):
            data[key] = data[key].isoformat() if data[key] else None
        return data


def run_table(
    table: str, engine: Engine, warehouse: Warehouse, lookback_seconds: int = 0
) -> LoadResult:
    contract = load_contract(table)
    started = utcnow()
    batch_id = f"{table}-{started:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"

    before = warehouse.get_watermark(table)
    extracted = extract_incremental(engine, contract, before, lookback_seconds)
    if extracted.extra_source_columns:
        log.warning(
            "%s: source has uncontracted columns %s (ignored)",
            table,
            extracted.extra_source_columns,
        )

    valid, quarantined = contract.validate(extracted.rows)

    # Advance past every row we have *seen*, quarantined ones included: a bad row is parked
    # for review instead of blocking the feed, and is picked up again once fixed at source
    # (fixing it bumps its updated_at). The watermark never moves backwards.
    seen = [
        r[contract.watermark_column]
        for r in extracted.rows
        if r.get(contract.watermark_column) is not None
    ]
    after = max([*seen, *([before] if before else [])], default=None)

    loaded = warehouse.apply_batch(
        contract,
        valid,
        quarantined,
        batch_id=batch_id,
        started_at=started,
        watermark_before=before,
        watermark_after=after,
        extracted=len(extracted.rows),
        extra_columns=extracted.extra_source_columns,
    )

    result = LoadResult(
        table, batch_id, len(extracted.rows), loaded, len(quarantined), before, after
    )
    log.info("loaded %s", result.as_dict())
    return result


def run_all(settings: Settings | None = None, tables: tuple[str, ...] = TABLES) -> list[LoadResult]:
    settings = settings or Settings.from_env()
    engine = create_engine(settings.source_db_url)
    try:
        with Warehouse(settings.warehouse_path) as wh:
            return [run_table(t, engine, wh, settings.lookback_seconds) for t in tables]
    finally:
        engine.dispose()

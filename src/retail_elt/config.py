"""Runtime settings, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    source_db_url: str
    warehouse_path: Path
    lookback_seconds: int
    sink: str = "duckdb"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            source_db_url=os.environ.get(
                "SOURCE_DB_URL",
                "postgresql+psycopg://retail:retail@localhost:5432/retail_source",
            ),
            warehouse_path=Path(os.environ.get("WAREHOUSE_PATH", "warehouse/retail.duckdb")),
            lookback_seconds=int(os.environ.get("WATERMARK_LOOKBACK_SECONDS", "0")),
            sink=os.environ.get("WAREHOUSE_SINK", "duckdb"),
        )


def utcnow() -> datetime:
    """Naive UTC 'now' (the project stores all timestamps as naive UTC)."""
    return datetime.now(UTC).replace(tzinfo=None, microsecond=0)

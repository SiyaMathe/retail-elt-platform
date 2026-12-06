from __future__ import annotations

import os
import warnings
from pathlib import Path

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import SAWarning

from retail_elt import source_db
from retail_elt.warehouse import Warehouse

warnings.filterwarnings("ignore", category=SAWarning)  # SQLite stores Decimals as floats

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def source(tmp_path):
    """A seeded source database.

    Uses SOURCE_DB_URL (Postgres in CI and Docker) when set, otherwise a throwaway SQLite file
    so the unit tests run anywhere with no services.
    """
    url = os.environ.get("TEST_SOURCE_DB_URL") or f"sqlite:///{tmp_path / 'source.db'}"
    engine = create_engine(url)
    source_db.drop_schema(engine)
    source_db.seed(engine, n_customers=20, n_products=8, n_orders=60)
    yield engine
    source_db.drop_schema(engine)
    engine.dispose()


@pytest.fixture
def warehouse_path(tmp_path) -> Path:
    return tmp_path / "warehouse" / "retail.duckdb"


@pytest.fixture
def warehouse(warehouse_path):
    with Warehouse(warehouse_path) as wh:
        yield wh

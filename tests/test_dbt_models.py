"""End-to-end: load the warehouse, build dbt, change the source, load + build again.

Proves SCD2 history, the point-in-time join and the incremental fact against real dbt runs.
"""

import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from retail_elt import TABLES, source_db
from retail_elt.pipeline import run_table
from retail_elt.warehouse import Warehouse

REPO_ROOT = Path(__file__).resolve().parents[1]

pytest.importorskip("dbt.adapters.duckdb")
pytestmark = pytest.mark.dbt
DBT = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")

CHANGE_TIME = datetime(2026, 11, 1, 9, 0)


def dbt_build(tmp_path):
    """Run dbt as its own process, exactly as Airflow's BashOperator does."""
    cmd = [
        DBT,
        "build",
        "--project-dir",
        str(REPO_ROOT / "dbt"),
        "--profiles-dir",
        str(REPO_ROOT / "dbt"),
        "--target-path",
        str(tmp_path / "dbt_target"),
        "--log-path",
        str(tmp_path / "dbt_logs"),
        "--no-use-colors",
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    assert result.returncode == 0, f"dbt build failed:\n{result.stdout[-4000:]}"


def load(source, path):
    with Warehouse(path) as wh:
        for table in TABLES:
            run_table(table, source, wh)


def query(path, sql):
    with duckdb.connect(str(path), read_only=True) as conn:
        return conn.execute(sql).fetchall()


def test_two_cycles_build_scd2_history_and_point_in_time_facts(
    source, warehouse_path, tmp_path, monkeypatch
):
    monkeypatch.setenv("WAREHOUSE_PATH", str(warehouse_path))

    load(source, warehouse_path)
    dbt_build(tmp_path)
    first_lines = query(warehouse_path, "SELECT count(*) FROM marts.fct_order_lines")[0][0]

    source_db.simulate_changes(source, now=CHANGE_TIME, rng_seed=5)
    load(source, warehouse_path)
    dbt_build(tmp_path)

    # SCD2: the five changed customers (plus the soft-deleted one) now have two versions.
    versioned = query(
        warehouse_path,
        """
        SELECT count(*) FROM (
            SELECT customer_id FROM marts.dim_customer GROUP BY 1 HAVING count(*) > 1)""",
    )[0][0]
    assert versioned >= 5

    # Old orders keep the customer version that was valid when they were placed.
    mismatched = query(
        warehouse_path,
        """
        SELECT count(*) FROM marts.fct_order_lines f
        JOIN marts.dim_customer d USING (customer_sk)
        WHERE NOT (f.order_ts >= d.valid_from AND f.order_ts < d.valid_to)""",
    )[0][0]
    assert mismatched == 0
    historic = query(
        warehouse_path,
        """
        SELECT count(*) FROM marts.fct_order_lines f
        JOIN marts.dim_customer d USING (customer_sk) WHERE NOT d.is_current""",
    )[0][0]
    assert historic > 0

    # The incremental fact grew by exactly the new lines and still matches raw.
    lines, raw_items = query(
        warehouse_path,
        """
        SELECT (SELECT count(*) FROM marts.fct_order_lines),
               (SELECT count(*) FROM raw.order_items)""",
    )[0]
    assert lines == raw_items > first_lines

    # Cancelled or soft-deleted lines are flagged void, not dropped.
    void, expected = query(
        warehouse_path,
        """
        SELECT (SELECT count(*) FROM marts.fct_order_lines WHERE is_void),
               (SELECT count(*) FROM raw.order_items i JOIN raw.orders o USING (order_id)
                WHERE o.status = 'cancelled' OR o.is_deleted OR i.is_deleted)""",
    )[0]
    assert void == expected

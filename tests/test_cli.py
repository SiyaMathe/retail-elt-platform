"""The CLI wires factories, loader and adapters together."""

import json

from retail_elt.cli import main


def source_url(engine):
    return engine.url.render_as_string(hide_password=False)


def test_run_loads_into_the_configured_warehouse(source, warehouse_path, monkeypatch, capsys):
    monkeypatch.setenv("SOURCE_DB_URL", source_url(source))
    monkeypatch.setenv("WAREHOUSE_PATH", str(warehouse_path))
    assert main(["run", "--table", "customers"]) == 0
    [result] = json.loads(capsys.readouterr().out)
    assert result["table"] == "customers" and result["loaded"] == 20
    assert warehouse_path.exists()


def test_dry_run_validates_without_touching_the_warehouse(
    source, warehouse_path, monkeypatch, capsys
):
    monkeypatch.setenv("SOURCE_DB_URL", source_url(source))
    monkeypatch.setenv("WAREHOUSE_PATH", str(warehouse_path))
    assert main(["run", "--dry-run"]) == 0
    results = json.loads(capsys.readouterr().out)
    assert [r["table"] for r in results] == ["customers", "products", "orders", "order_items"]
    assert all(r["loaded"] > 0 for r in results)
    assert not warehouse_path.exists()


def test_source_flag_loads_a_csv_drop(tmp_path, warehouse_path, monkeypatch, capsys):
    drop = tmp_path / "drop"
    drop.mkdir()
    (drop / "products.csv").write_text(
        "product_id,sku,name,category,unit_price,created_at,updated_at,deleted_at\n"
        "1,SKU-00001,Lamp,Home,199.00,2026-01-01,2026-01-01T09:00:00,\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("WAREHOUSE_PATH", str(warehouse_path))
    url = f"csv:///{drop.as_posix().lstrip('/')}"
    assert main(["run", "--table", "products", "--source", url]) == 0
    [result] = json.loads(capsys.readouterr().out)
    assert result["loaded"] == 1

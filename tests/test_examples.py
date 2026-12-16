"""The sample CSV drop in examples/ loads through the real adapters."""

from pathlib import Path

from retail_elt.pipeline import IncrementalLoader
from retail_elt.sinks import InMemorySink
from retail_elt.sources import CsvSource

DROP = Path(__file__).resolve().parents[1] / "examples" / "csv_drop"


def test_sample_drop_loads_and_quarantines_the_bad_customer():
    sink = InMemorySink()
    loader = IncrementalLoader(CsvSource(DROP), sink)
    customers, products = loader.run_many(["customers", "products"])

    assert (customers.loaded, customers.quarantined) == (2, 1)
    [(row, reasons)] = sink.quarantine["customers"].values()
    assert row["customer_id"] == 503 and "email" in reasons[0]

    assert (products.loaded, products.quarantined) == (4, 0)
    deleted = [r["product_id"] for r in sink.rows("products") if r["is_deleted"]]
    assert deleted == [104]


def test_sample_drop_dry_run_from_the_cli(capsys):
    from retail_elt.cli import main

    assert (
        main(
            [
                "run",
                "--dry-run",
                "--table",
                "products",
                "--source",
                f"csv:///{DROP.as_posix().lstrip('/')}",
            ]
        )
        == 0
    )
    assert '"loaded": 4' in capsys.readouterr().out

from datetime import datetime

from retail_elt.contracts import load_contract
from retail_elt.ports import Batch, QuarantinedRow


def test_batch_exposes_its_table():
    batch = Batch(
        contract=load_contract("orders"),
        rows=[],
        quarantined=[QuarantinedRow(row={"order_id": 0}, reasons=["order_id: below minimum"])],
        batch_id="b1",
        started_at=datetime(2026, 1, 1),
        watermark_before=None,
        watermark_after=None,
        extracted=1,
    )
    assert batch.table == "orders"
    assert batch.extra_columns == []

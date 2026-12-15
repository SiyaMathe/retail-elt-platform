from datetime import datetime
from decimal import Decimal

import pytest

from retail_elt import TABLES
from retail_elt.contracts import SchemaDriftError, load_contract, parse_contract

TS = datetime(2026, 3, 1, 12, 0)


def good_customer(**overrides):
    row = {
        "customer_id": 1,
        "first_name": "Thandi",
        "last_name": "Nkosi",
        "email": "thandi@example.com",
        "city": "Durban",
        "country": "ZA",
        "segment": "consumer",
        "created_at": TS,
        "updated_at": TS,
        "deleted_at": None,
    }
    row.update(overrides)
    return row


@pytest.mark.parametrize("table", TABLES)
def test_every_table_has_a_valid_contract(table):
    contract = load_contract(table)
    assert contract.table == table
    assert contract.watermark_column == "updated_at"
    assert set(contract.primary_key) <= set(contract.column_names)


def test_valid_row_passes():
    valid, quarantined = load_contract("customers").validate([good_customer()])
    assert len(valid) == 1 and quarantined == []


@pytest.mark.parametrize(
    ("override", "expected_reason"),
    [
        ({"email": "not-an-email"}, "email"),
        ({"email": None}, "null not allowed"),
        ({"country": "FR"}, "not in"),
        ({"segment": "vip"}, "not in"),
        ({"customer_id": 0}, "below minimum"),
        ({"customer_id": "1"}, "expected integer"),
        ({"updated_at": "2026-03-01"}, "expected timestamp"),
    ],
)
def test_rule_violations_are_quarantined_with_a_reason(override, expected_reason):
    valid, quarantined = load_contract("customers").validate([good_customer(**override)])
    assert valid == []
    assert any(expected_reason in reason for reason in quarantined[0]["reasons"])


def test_decimal_bounds():
    contract = load_contract("order_items")
    row = {
        "order_item_id": 1,
        "order_id": 1,
        "product_id": 1,
        "quantity": 1,
        "unit_price": Decimal("10.00"),
        "discount": Decimal("0.95"),
        "created_at": TS,
        "updated_at": TS,
        "deleted_at": None,
    }
    _, quarantined = contract.validate([row])
    assert "above maximum" in quarantined[0]["reasons"][0]


def test_bool_is_not_accepted_as_integer():
    _, quarantined = load_contract("customers").validate([good_customer(customer_id=True)])
    assert "got bool" in quarantined[0]["reasons"][0]


def test_missing_contracted_column_is_a_breaking_change():
    contract = load_contract("customers")
    with pytest.raises(SchemaDriftError, match="email"):
        contract.check_schema(set(contract.column_names) - {"email"})


def test_extra_source_columns_are_reported_not_fatal():
    contract = load_contract("customers")
    assert contract.check_schema({*contract.column_names, "loyalty_tier"}) == ["loyalty_tier"]


def test_contract_rejects_unknown_type_and_bad_keys():
    base = {
        "table": "t",
        "primary_key": ["id"],
        "watermark_column": "updated_at",
        "columns": {"id": {"type": "integer"}, "updated_at": {"type": "timestamp"}},
    }
    parse_contract(base)
    with pytest.raises(ValueError, match="unknown type"):
        parse_contract({**base, "columns": {**base["columns"], "x": {"type": "money"}}})
    with pytest.raises(ValueError, match="not a contracted column"):
        parse_contract({**base, "primary_key": ["missing"]})


def test_contract_rules_compile_to_check_objects():
    rule = next(c for c in load_contract("customers").columns if c.name == "email")
    assert [type(c).__name__ for c in rule.checks()] == ["NotNull", "OfType", "MatchesPattern"]


def test_several_rules_on_one_row_are_all_reported():
    _, quarantined = load_contract("customers").validate(
        [good_customer(email="nope", country="FR", customer_id=0)]
    )
    reasons = quarantined[0]["reasons"]
    assert len(reasons) == 3
    assert {r.split(":")[0] for r in reasons} == {"customer_id", "email", "country"}

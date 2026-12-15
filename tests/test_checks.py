"""Each check fills in the template; run() and run_checks() are shared."""

from decimal import Decimal

import pytest

from retail_elt.contracts.checks import (
    AllowedValues,
    ColumnCheck,
    MatchesPattern,
    Maximum,
    Minimum,
    NotNull,
    OfType,
    run_checks,
)


@pytest.mark.parametrize(
    ("check", "good", "bad", "reason"),
    [
        (NotNull("c"), 1, None, "c: null not allowed"),
        (OfType("c", "integer"), 1, "1", "c: expected integer, got str"),
        (OfType("c", "integer"), 1, True, "c: expected integer, got bool"),
        (OfType("c", "boolean"), True, 1, "c: expected boolean, got int"),
        (AllowedValues("c", ["a", "b"]), "a", "z", "c: 'z' not in ['a', 'b']"),
        (MatchesPattern("c", r"\d+"), "42", "4x", r"c: '4x' does not match \d+"),
        (Minimum("c", 0), Decimal("0"), Decimal("-1"), "c: -1 below minimum 0"),
        (Maximum("c", 1), 1, 2, "c: 2 above maximum 1"),
    ],
)
def test_each_check_passes_good_values_and_explains_bad_ones(check, good, bad, reason):
    assert check.run(good) is None
    assert check.run(bad) == reason


@pytest.mark.parametrize("check", [OfType("c", "string"), Minimum("c", 0), AllowedValues("c", [])])
def test_nulls_are_left_to_not_null(check):
    assert check.run(None) is None


def test_a_failed_gate_skips_the_remaining_checks():
    checks = [NotNull("c"), OfType("c", "integer"), Minimum("c", 1)]
    assert run_checks(checks, None) == ["c: null not allowed"]
    assert run_checks(checks, "x") == ["c: expected integer, got str"]
    assert run_checks(checks, 0) == ["c: 0 below minimum 1"]


def test_non_gate_failures_are_all_reported():
    checks = [MatchesPattern("c", "[a-z]+"), AllowedValues("c", ["ok"])]
    assert len(run_checks(checks, "BAD")) == 2


def test_a_new_rule_is_just_a_subclass():
    class Even(ColumnCheck):
        def evaluate(self, value):
            return value % 2 == 0

        def describe_failure(self, value):
            return f"{value} is odd"

    assert Even("n").run(3) == "n: 3 is odd"
    assert Even("n").run(None) is None


def test_the_base_class_cannot_be_used_directly():
    with pytest.raises(TypeError):
        ColumnCheck("c")  # type: ignore[abstract]

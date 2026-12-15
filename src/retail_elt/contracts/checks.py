"""Row-level contract checks, one class per kind of rule (Template Method pattern).

:meth:`ColumnCheck.run` is the fixed algorithm every check follows::

    applies_to(value)?  -- no  --> pass (e.g. NULLs are only judged by NotNull)
          | yes
    evaluate(value)?    -- yes --> pass
          | no
    "<column>: " + describe_failure(value)

Subclasses fill in only ``evaluate`` and ``describe_failure`` (and, rarely, the
``applies_to`` hook). A new kind of rule is a new subclass; the contract code that runs the
checks does not change.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import Collection
from datetime import datetime
from decimal import Decimal
from typing import Any, ClassVar

# contract type -> accepted Python types
PYTHON_TYPES: dict[str, tuple[type, ...]] = {
    "integer": (int,),
    "string": (str,),
    "decimal": (Decimal, int, float),
    "timestamp": (datetime,),
    "boolean": (bool,),
}


class ColumnCheck(ABC):
    """One rule applied to one column's value."""

    #: A failed gate check (null, type) means the remaining checks for the column are skipped:
    #: there is no point range-checking a value of the wrong type.
    is_gate: ClassVar[bool] = False

    def __init__(self, column: str) -> None:
        self.column = column

    def run(self, value: Any) -> str | None:
        """The template method: return a failure reason, or None if the value passes."""
        if not self.applies_to(value) or self.evaluate(value):
            return None
        return f"{self.column}: {self.describe_failure(value)}"

    def applies_to(self, value: Any) -> bool:
        """Hook: by default NULLs are not this check's business."""
        return value is not None

    @abstractmethod
    def evaluate(self, value: Any) -> bool:
        """True if ``value`` satisfies the rule."""

    @abstractmethod
    def describe_failure(self, value: Any) -> str:
        """Why ``value`` failed, for the quarantine record."""

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.column!r})"


class NotNull(ColumnCheck):
    is_gate = True

    def applies_to(self, value: Any) -> bool:
        return True

    def evaluate(self, value: Any) -> bool:
        return value is not None

    def describe_failure(self, value: Any) -> str:
        return "null not allowed"


class OfType(ColumnCheck):
    is_gate = True

    def __init__(self, column: str, type_name: str) -> None:
        super().__init__(column)
        self.type_name = type_name
        self.accepted = PYTHON_TYPES[type_name]

    def evaluate(self, value: Any) -> bool:
        # bool is a subclass of int in Python; only a boolean column may hold one.
        if isinstance(value, bool) and self.type_name != "boolean":
            return False
        return isinstance(value, self.accepted)

    def describe_failure(self, value: Any) -> str:
        return f"expected {self.type_name}, got {type(value).__name__}"


class AllowedValues(ColumnCheck):
    def __init__(self, column: str, allowed: Collection[Any]) -> None:
        super().__init__(column)
        self.allowed = tuple(allowed)

    def evaluate(self, value: Any) -> bool:
        return value in self.allowed

    def describe_failure(self, value: Any) -> str:
        return f"'{value}' not in {list(self.allowed)}"


class MatchesPattern(ColumnCheck):
    def __init__(self, column: str, pattern: str) -> None:
        super().__init__(column)
        self.pattern = pattern
        self.regex = re.compile(pattern)

    def evaluate(self, value: Any) -> bool:
        return self.regex.fullmatch(str(value)) is not None

    def describe_failure(self, value: Any) -> str:
        return f"'{value}' does not match {self.pattern}"


class Minimum(ColumnCheck):
    def __init__(self, column: str, bound: float) -> None:
        super().__init__(column)
        self.bound = bound

    def evaluate(self, value: Any) -> bool:
        return bool(value >= self.bound)

    def describe_failure(self, value: Any) -> str:
        return f"{value} below minimum {self.bound}"


class Maximum(ColumnCheck):
    def __init__(self, column: str, bound: float) -> None:
        super().__init__(column)
        self.bound = bound

    def evaluate(self, value: Any) -> bool:
        return bool(value <= self.bound)

    def describe_failure(self, value: Any) -> str:
        return f"{value} above maximum {self.bound}"


def run_checks(checks: list[ColumnCheck], value: Any) -> list[str]:
    """Run a column's checks in order, stopping after a failed gate check."""
    reasons = []
    for check in checks:
        reason = check.run(value)
        if reason is not None:
            reasons.append(reason)
            if check.is_gate:
                break
    return reasons

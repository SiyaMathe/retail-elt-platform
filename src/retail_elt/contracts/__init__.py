"""Data contracts: YAML files that define each source feed's schema and row-level rules."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache, cached_property
from importlib import resources
from typing import Any

import yaml

from retail_elt.contracts.checks import (
    PYTHON_TYPES,
    AllowedValues,
    ColumnCheck,
    MatchesPattern,
    Maximum,
    Minimum,
    NotNull,
    OfType,
    run_checks,
)

# contract type -> (DuckDB column type, accepted Python types)
TYPES: dict[str, tuple[str, tuple[type, ...]]] = {
    "integer": ("BIGINT", PYTHON_TYPES["integer"]),
    "string": ("VARCHAR", PYTHON_TYPES["string"]),
    "decimal": ("DECIMAL(12, 2)", PYTHON_TYPES["decimal"]),
    "timestamp": ("TIMESTAMP", PYTHON_TYPES["timestamp"]),
    "boolean": ("BOOLEAN", PYTHON_TYPES["boolean"]),
}


class SchemaDriftError(RuntimeError):
    """Raised when the source no longer provides a contracted column (a breaking change)."""


@dataclass(frozen=True)
class ColumnRule:
    name: str
    type: str
    nullable: bool = True
    pattern: str | None = None
    allowed: tuple[Any, ...] | None = None
    min: float | None = None
    max: float | None = None

    @property
    def duckdb_type(self) -> str:
        return TYPES[self.type][0]

    def checks(self) -> list[ColumnCheck]:
        """This column's rules as check objects, gate checks (null, type) first."""
        checks: list[ColumnCheck] = []
        if not self.nullable:
            checks.append(NotNull(self.name))
        checks.append(OfType(self.name, self.type))
        if self.allowed is not None:
            checks.append(AllowedValues(self.name, self.allowed))
        if self.pattern is not None:
            checks.append(MatchesPattern(self.name, self.pattern))
        if self.min is not None:
            checks.append(Minimum(self.name, self.min))
        if self.max is not None:
            checks.append(Maximum(self.name, self.max))
        return checks


@dataclass(frozen=True)
class Contract:
    table: str
    owner: str
    primary_key: tuple[str, ...]
    watermark_column: str
    soft_delete_column: str | None
    columns: tuple[ColumnRule, ...]

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def check_schema(self, source_columns: set[str]) -> list[str]:
        """Fail on missing contracted columns; return extra source columns (ignored, logged)."""
        missing = [c for c in self.column_names if c not in source_columns]
        if missing:
            raise SchemaDriftError(
                f"{self.table}: source is missing contracted columns {missing}. "
                f"Contract owner '{self.owner}' must agree a new contract version."
            )
        return sorted(source_columns - set(self.column_names))

    @cached_property
    def _checks(self) -> dict[str, list[ColumnCheck]]:
        return {rule.name: rule.checks() for rule in self.columns}

    def row_violations(self, row: dict[str, Any]) -> list[str]:
        reasons: list[str] = []
        for name, checks in self._checks.items():
            reasons.extend(run_checks(checks, row.get(name)))
        return reasons

    def validate(
        self, rows: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Split rows into (valid, quarantined); quarantined rows carry their reasons."""
        valid: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        for row in rows:
            reasons = self.row_violations(row)
            if reasons:
                quarantined.append({"row": row, "reasons": reasons})
            else:
                valid.append(row)
        return valid, quarantined


def parse_contract(spec: dict[str, Any]) -> Contract:
    columns = []
    for name, rule in spec["columns"].items():
        if rule["type"] not in TYPES:
            raise ValueError(f"{spec['table']}.{name}: unknown type {rule['type']}")
        allowed = rule.get("allowed")
        columns.append(
            ColumnRule(
                name=name,
                type=rule["type"],
                nullable=rule.get("nullable", True),
                pattern=rule.get("pattern"),
                allowed=tuple(allowed) if allowed is not None else None,
                min=rule.get("min"),
                max=rule.get("max"),
            )
        )
    contract = Contract(
        table=spec["table"],
        owner=spec.get("owner", "unknown"),
        primary_key=tuple(spec["primary_key"]),
        watermark_column=spec["watermark_column"],
        soft_delete_column=spec.get("soft_delete_column"),
        columns=tuple(columns),
    )
    for key in (*contract.primary_key, contract.watermark_column):
        if key not in contract.column_names:
            raise ValueError(f"{contract.table}: '{key}' is not a contracted column")
    return contract


@cache
def load_contract(table: str) -> Contract:
    text = resources.files(__package__).joinpath(f"{table}.yml").read_text(encoding="utf-8")
    return parse_contract(yaml.safe_load(text))

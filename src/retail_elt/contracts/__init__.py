"""Data contracts: YAML files that define each source feed's schema and row-level rules."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from functools import cache
from importlib import resources
from typing import Any

import yaml

# contract type -> (DuckDB column type, accepted Python types)
TYPES: dict[str, tuple[str, tuple[type, ...]]] = {
    "integer": ("BIGINT", (int,)),
    "string": ("VARCHAR", (str,)),
    "decimal": ("DECIMAL(12, 2)", (Decimal, int, float)),
    "timestamp": ("TIMESTAMP", (datetime,)),
    "boolean": ("BOOLEAN", (bool,)),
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


@dataclass(frozen=True)
class Contract:
    table: str
    owner: str
    primary_key: tuple[str, ...]
    watermark_column: str
    soft_delete_column: str | None
    columns: tuple[ColumnRule, ...]
    _patterns: dict[str, re.Pattern] = field(default_factory=dict, compare=False, repr=False)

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

    def row_violations(self, row: dict[str, Any]) -> list[str]:
        reasons = []
        for rule in self.columns:
            value = row.get(rule.name)
            if value is None:
                if not rule.nullable:
                    reasons.append(f"{rule.name}: null not allowed")
                continue
            if isinstance(value, bool) and rule.type != "boolean":
                reasons.append(f"{rule.name}: expected {rule.type}, got bool")
                continue
            if not isinstance(value, TYPES[rule.type][1]):
                reasons.append(f"{rule.name}: expected {rule.type}, got {type(value).__name__}")
                continue
            if rule.allowed is not None and value not in rule.allowed:
                reasons.append(f"{rule.name}: '{value}' not in {list(rule.allowed)}")
            if rule.pattern is not None:
                pattern = self._patterns.setdefault(rule.name, re.compile(rule.pattern))
                if not pattern.fullmatch(str(value)):
                    reasons.append(f"{rule.name}: '{value}' does not match {rule.pattern}")
            if rule.min is not None and value < rule.min:
                reasons.append(f"{rule.name}: {value} below minimum {rule.min}")
            if rule.max is not None and value > rule.max:
                reasons.append(f"{rule.name}: {value} above maximum {rule.max}")
        return reasons

    def validate(self, rows: list[dict[str, Any]]) -> tuple[list[dict], list[dict]]:
        """Split rows into (valid, quarantined); quarantined rows carry their reasons."""
        valid, quarantined = [], []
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

"""The two interfaces the load pipeline depends on: where rows come from and where they go.

The pipeline only ever talks to a :class:`Source` and a :class:`Sink`. Concrete adapters
(Postgres/SQLite via SQLAlchemy, CSV drops, DuckDB, an in-memory sink) live in their own
modules and are chosen at runtime, so adding a new system means adding one class - the
pipeline itself does not change (open/closed, dependency inversion).

Both are :class:`typing.Protocol` classes: an adapter satisfies them structurally, by having
the right methods, without inheriting from anything.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from retail_elt.contracts import Contract

Row = dict[str, Any]


@dataclass(frozen=True)
class QuarantinedRow:
    """A row that broke its contract, and why."""

    row: Row
    reasons: list[str]


@dataclass(frozen=True)
class Batch:
    """Everything a sink needs to apply one incremental load atomically."""

    contract: Contract
    rows: list[Row]
    quarantined: list[QuarantinedRow]
    batch_id: str
    started_at: datetime
    watermark_before: datetime | None
    watermark_after: datetime | None
    extracted: int
    extra_columns: list[str] = field(default_factory=list)

    @property
    def table(self) -> str:
        return self.contract.table


@runtime_checkable
class Source(Protocol):
    """A system rows are extracted from."""

    def column_names(self, table: str) -> set[str]:
        """The columns the source currently exposes for ``table`` (for schema-drift checks)."""
        ...

    def read_since(self, contract: Contract, since: datetime | None) -> list[Row]:
        """Rows whose watermark column is ``>= since`` (all rows when ``since`` is None),
        ordered by the watermark column, typed as the contract declares."""
        ...

    def close(self) -> None: ...


@runtime_checkable
class Sink(Protocol):
    """A system rows are loaded into. ``write`` must be all-or-nothing."""

    def get_watermark(self, table: str) -> datetime | None: ...

    def write(self, batch: Batch) -> int:
        """Upsert valid rows, park quarantined ones, advance the watermark and log the run,
        atomically. Returns the number of distinct keys loaded."""
        ...

    def close(self) -> None: ...

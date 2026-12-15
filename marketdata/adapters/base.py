"""Base adapter interface and canonical result types."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field

import polars as pl


@dataclass(frozen=True)
class QualityIssue:
    """Represents a single validation failure to be recorded in ``quality_log``."""

    table_name: str
    rule_name: str
    offending_key: str
    reason: str


@dataclass
class ValidationReport:
    """Summary of adapter-level parsing and schema validation."""

    rows_read: int = 0
    rows_valid: int = 0
    rows_invalid: int = 0
    issues: list[QualityIssue] = field(default_factory=list)


@dataclass
class AdapterResult:
    """Canonical output returned by adapters (never written to store directly)."""

    table_name: str
    key_columns: tuple[str, ...]
    data: pl.DataFrame
    source: str
    report: ValidationReport = field(default_factory=ValidationReport)
    metadata: dict[str, object] = field(default_factory=dict)


class BaseAdapter(ABC):
    """Abstract base class for all market data source adapters."""

    source_name: str

    @abstractmethod
    def fetch(self, *args: object, **kwargs: object) -> AdapterResult:
        """Fetch data from the source and return it in canonical schema."""

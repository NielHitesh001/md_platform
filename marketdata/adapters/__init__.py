"""Data source adapters."""

from marketdata.adapters.base import AdapterResult, BaseAdapter, QualityIssue, ValidationReport
from marketdata.adapters.csv_adapter import CSV_TABLE_SPECS, CsvAdapter
from marketdata.adapters.fred_adapter import FredAdapter
from marketdata.adapters.sec_edgar_adapter import (
    SecEdgarFundamentalsAdapter,
    SecSecurityMasterAdapter,
)
from marketdata.adapters.tiingo_adapter import TiingoAdapter

__all__ = [
    "AdapterResult",
    "BaseAdapter",
    "CSV_TABLE_SPECS",
    "CsvAdapter",
    "FredAdapter",
    "QualityIssue",
    "SecEdgarFundamentalsAdapter",
    "SecSecurityMasterAdapter",
    "TiingoAdapter",
    "ValidationReport",
]

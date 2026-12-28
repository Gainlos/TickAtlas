"""A-share adapters package (SZSE/SSE dual CSV, MBP snapshot, single MBO, local catalog)."""

from .catalog import scan_local_catalog
from .dual_csv import RawMergedStream, inspect_csv_headers, load_dual_table_csv, load_single_mbo_csv
from .mbp_snapshot import load_mbp_snapshot_csv
from .schema import DataAuditReport, DataCapabilities

__all__ = [
    "DataAuditReport",
    "DataCapabilities",
    "RawMergedStream",
    "inspect_csv_headers",
    "load_dual_table_csv",
    "load_mbp_snapshot_csv",
    "load_single_mbo_csv",
    "scan_local_catalog",
]

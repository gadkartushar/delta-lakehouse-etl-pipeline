"""Paths and small pure helpers (no Spark imports, so they are unit-testable)."""
import os
import re
from datetime import date
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.environ.get("DATA_DIR", PROJECT_ROOT / "data" / "raw"))
LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", PROJECT_ROOT / "lake"))
REPORT_DIR = Path(os.environ.get("REPORT_DIR", PROJECT_ROOT / "reports" / "quality"))

# Quality-gate thresholds (override with env vars if your files are smaller)
MIN_ROWS = int(os.environ.get("DQ_MIN_ROWS", "100000"))
MAX_REJECTED_RATIO = float(os.environ.get("DQ_MAX_REJECTED_RATIO", "0.05"))
MAX_DUPLICATE_RATIO = float(os.environ.get("DQ_MAX_DUPLICATE_RATIO", "0.01"))
REQUIRED_KEY_COLUMNS = ["vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
                        "pulocationid", "dolocationid", "total_amount"]
REQUIRED_NON_NULL_COLUMNS = REQUIRED_KEY_COLUMNS + ["trip_distance", "fare_amount"]


def layer_path(layer: str, table: str) -> str:
    """e.g. layer_path('bronze', 'yellow_trips') -> <LAKE_ROOT>/bronze/yellow_trips"""
    return str(LAKE_ROOT / layer / table)


def trips_filename(month: str) -> str:
    validate_month(month)
    return f"yellow_tripdata_{month}.parquet"


def trips_file(month: str) -> str:
    return str(DATA_DIR / trips_filename(month))


def validate_month(month: str) -> None:
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError(f"Month must be YYYY-MM with a zero-padded month, got {month!r}")
    try:
        year, mon = (int(x) for x in month.split("-"))
        date(year, mon, 1)
    except Exception as exc:
        raise ValueError(f"Month must look like YYYY-MM, got {month!r}") from exc


def month_bounds(month: str) -> tuple:
    """Return (first day, first day of next month) as 'YYYY-MM-DD' strings."""
    validate_month(month)
    year, mon = (int(x) for x in month.split("-"))
    start = date(year, mon, 1)
    nxt = date(year + (mon == 12), 1 if mon == 12 else mon + 1, 1)
    return start.isoformat(), nxt.isoformat()

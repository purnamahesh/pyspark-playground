"""Seeds, paths and the fixed design choices for the M0 generator."""

from pathlib import Path

SEED = 42
TIMELINE_START = "2025-01-01"
TIMELINE_WINDOW_DAYS = 365
OPEN_END = "9999-12-31"
S_FRACTION = 0.10

# About 5% of orders that have lines are cloned onto the bulk buyer.
BULK_CLONE_RATE = 0.05
# About 10% of orders gain one extra line for the promotional product.
PROMO_LINE_RATE = 0.10

JDBC_URL = "jdbc:postgresql://instacart:5432/instacart"
JDBC_USER = "admin"
JDBC_PASSWORD = "admin"
RAW_CSV = "s3a://raw/InstaCart"

REGIONS = (
    "Northeast",
    "Midwest",
    "South",
    "West",
    "Mid-Atlantic",
    "Plains",
    "Mountain",
    "Pacific",
)
REGION_WEIGHTS = (0.25, 0.20, 0.15, 0.12, 0.10, 0.08, 0.06, 0.04)

STORE_COUNT = 16
STORE_TYPES = ("grocery", "club", "convenience")

CAMPAIGN_NAMES = (
    "spring sale",
    "summer BBQ",
    "back to school",
    "Black Friday",
    "holiday",
    "new year",
    "easter",
    "memorial day",
    "labor day",
    "halloween",
)

# Index of the campaign that overlaps the previous one, and only in the first year.
PLANNED_OVERLAP_INDEX = 1

WORK_DIR = Path(__file__).resolve().parents[2]
PROFILING_DIR = WORK_DIR / "profiling"
REPORT_PATH = PROFILING_DIR / "generation_report.md"
ERASURE_PATH = PROFILING_DIR / "erasure_schedule.csv"

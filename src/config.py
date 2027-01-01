"""Shared configuration and Spark session factory for ClaimLens.

All paths resolve dynamically relative to PROJECT_ROOT so the project works
even when the workspace directory path contains spaces.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold_powerbi"

OUTPUTS_DIR = PROJECT_ROOT / "outputs"
METRICS_DIR = OUTPUTS_DIR / "metrics"
MODELS_DIR = OUTPUTS_DIR / "models"
PLOTS_DIR = OUTPUTS_DIR / "plots"
SPARK_TMP_DIR = OUTPUTS_DIR / "_spark_tmp"
WAREHOUSE_DIR = SPARK_TMP_DIR / "warehouse"

RAW_FILES: dict[str, str] = {
    "train_labels": "Train-1542865627584.csv",
    "test_labels": "Test-1542969243754.csv",
    "train_bene": "Train_Beneficiarydata-1542865627584.csv",
    "test_bene": "Test_Beneficiarydata-1542969243754.csv",
    "train_ip": "Train_Inpatientdata-1542865627584.csv",
    "test_ip": "Test_Inpatientdata-1542969243754.csv",
    "train_op": "Train_Outpatientdata-1542865627584.csv",
    "test_op": "Test_Outpatientdata-1542969243754.csv",
}

RANDOM_SEED = 42
REFERENCE_AGE_DATE = "2009-12-01"
MONETARY_UNIT_LABEL = "monetary units"

# Literal string placeholders converted defensively to SQL NULL during ingestion.
NULL_LIKE_TOKENS: tuple[str, ...] = ("NA", "N/A", "null", "NULL", "None")

# Provenance mapping for the 11 chronic condition columns.
# Original raw dataset typos/casing are preserved as keys (e.g. Osteoporasis,
# rheumatoidarthritis, stroke). Raw coding: 1 = condition present, 2 = absent.
CHRONIC_COND_MAP: dict[str, str] = {
    "ChronicCond_Alzheimer": "chronic_alzheimer",
    "ChronicCond_Heartfailure": "chronic_heartfailure",
    "ChronicCond_KidneyDisease": "chronic_kidneydisease",
    "ChronicCond_Cancer": "chronic_cancer",
    "ChronicCond_ObstrPulmonary": "chronic_obstrpulmonary",
    "ChronicCond_Depression": "chronic_depression",
    "ChronicCond_Diabetes": "chronic_diabetes",
    "ChronicCond_IschemicHeart": "chronic_ischemicheart",
    "ChronicCond_Osteoporasis": "chronic_osteoporosis",
    "ChronicCond_rheumatoidarthritis": "chronic_rheumatoidarthritis",
    "ChronicCond_stroke": "chronic_stroke",
}

# Retained in Silver Layer solely for quality audit/provenance (M14 governance).
AUDIT_ONLY_COLUMNS: dict[str, str] = {
    "Race": (
        "EXCLUDE_FROM_ML_FEATURES: retained only for quality/provenance audit; "
        "no official code dictionary for {1,2,3,5} and M14 discrimination risk."
    )
}

TARGET_SOURCE_COL = "PotentialFraud"
TARGET_COL = "historic_audit_flag"
TARGET_NOTE = (
    "Mapped from raw PotentialFraud ('Yes'->1, 'No'->0, test->NULL). "
    "Represents a historical audit signal for prioritisation only, not a legal determination."
)


def build_spark(
    app_name: str,
    driver_memory: str = "6g",
    shuffle_partitions: str = "8",
) -> SparkSession:
    """Create a configured local SparkSession pinned to Python 3.11."""
    if sys.version_info[:2] != (3, 11):
        raise RuntimeError(
            f"ClaimLens requires Python 3.11.x, but found "
            f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro} "
            f"at {sys.executable}"
        )

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    SPARK_TMP_DIR.mkdir(parents=True, exist_ok=True)
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.local.dir", str(SPARK_TMP_DIR.resolve()))
        .config("spark.sql.warehouse.dir", str(WAREHOUSE_DIR.resolve().as_uri()))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def dir_size_bytes(path: Path) -> int:
    """Return total byte size of a file or all files recursively inside a directory."""
    if not path.exists():
        return 0
    if path.is_file():
        return path.stat().st_size
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def bytes_to_mib(n: int) -> float:
    """Convert byte count to binary mebibytes (MiB)."""
    return round(n / (1024 * 1024), 4)

"""Stage 1 diagnostic smoke test for ClaimLens PySpark environment.

Verifies Python 3.11 runtime, Java/Hadoop native prerequisites, bundled
PySpark Hadoop JAR versions, all 8 raw healthcare claims CSV files, Python
worker round-trip, and Snappy Parquet read/write fidelity (including leading
zeros in string identifiers).
"""

from __future__ import annotations

import datetime as dt
import os
import shutil
import sys
import traceback
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SPARK_TMP_DIR = PROJECT_ROOT / "outputs" / "_spark_tmp"
WAREHOUSE_DIR = SPARK_TMP_DIR / "warehouse"
PARQUET_TMP_DIR = PROJECT_ROOT / "outputs" / "_tmp_smoke_parquet"

EXPECTED_FILES: list[tuple[str, int, int]] = [
    ("Train-1542865627584.csv", 5_410, 2),
    ("Test-1542969243754.csv", 1_353, 1),
    ("Train_Beneficiarydata-1542865627584.csv", 138_556, 25),
    ("Test_Beneficiarydata-1542969243754.csv", 63_968, 25),
    ("Train_Inpatientdata-1542865627584.csv", 40_474, 30),
    ("Test_Inpatientdata-1542969243754.csv", 9_551, 30),
    ("Train_Outpatientdata-1542865627584.csv", 517_737, 27),
    ("Test_Outpatientdata-1542969243754.csv", 125_841, 27),
]


def print_section(title: str) -> None:
    print(f"\n=== {title} ===")


def cleanup_dir(path: Path) -> list[str]:
    warnings: list[str] = []
    if path.exists():
        try:
            shutil.rmtree(path)
        except Exception as exc:
            warnings.append(f"Could not fully remove {path}: {exc}")
    return warnings


def main() -> int:
    failures: list[str] = []
    spark = None

    try:
        print_section("1. Runtime & Environment Checks")
        print(f"Project root       : {PROJECT_ROOT}")
        if " " in str(PROJECT_ROOT):
            print("NOTE               : Project root path contains spaces.")
        print(f"Python executable  : {sys.executable}")
        print(f"Python version     : {sys.version}")
        assert sys.version_info[:2] == (3, 11), (
            f"Expected Python 3.11.x, got {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
        )

        java_home = os.environ.get("JAVA_HOME", "")
        hadoop_home = os.environ.get("HADOOP_HOME", "")
        print(f"JAVA_HOME          : {java_home or '<NOT SET>'}")
        print(f"HADOOP_HOME        : {hadoop_home or '<NOT SET>'}")

        hadoop_bin = Path(hadoop_home or r"C:\hadoop") / "bin"
        winutils_path = hadoop_bin / "winutils.exe"
        hadoop_dll_path = hadoop_bin / "hadoop.dll"
        print(f"winutils.exe exists: {winutils_path.is_file()} ({winutils_path})")
        print(f"hadoop.dll exists  : {hadoop_dll_path.is_file()} ({hadoop_dll_path})")

        if not java_home:
            failures.append("JAVA_HOME is not set.")
        if not hadoop_home:
            failures.append("HADOOP_HOME is not set (falling back to default C:\\hadoop for probe).")
        if not winutils_path.is_file():
            failures.append(f"Missing {winutils_path} — set HADOOP_HOME to your Hadoop directory containing bin\\winutils.exe.")
        if not hadoop_dll_path.is_file():
            failures.append(f"Missing {hadoop_dll_path} — set HADOOP_HOME to your Hadoop directory containing bin\\hadoop.dll.")

        import numpy
        import pyarrow
        import pyspark
        from pyspark.sql import SparkSession
        from pyspark.sql import types as T

        print(f"PySpark version    : {pyspark.__version__}")
        print(f"NumPy version      : {numpy.__version__}")
        print(f"PyArrow version    : {pyarrow.__version__}")

        jars_dir = Path(pyspark.__file__).resolve().parent / "jars"
        hadoop_jars = sorted(
            p.name
            for p in jars_dir.glob("hadoop-*.jar")
            if p.name.startswith(("hadoop-client-api-", "hadoop-common-", "hadoop-client-runtime-"))
        )
        print(f"PySpark jars dir   : {jars_dir}")
        if hadoop_jars:
            print("Hadoop JARs        :")
            for jar_name in hadoop_jars:
                print(f"  - {jar_name}")
        else:
            all_hadoop_jars = sorted(p.name for p in jars_dir.glob("*hadoop*.jar"))
            print(f"Hadoop JARs (all)  : {all_hadoop_jars}")
            failures.append("Could not detect hadoop-client-api/hadoop-common JARs in pyspark/jars.")

        # Ensure driver and worker use the exact same Python 3.11 interpreter (process-level only).
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        print(f"PYSPARK_PYTHON     : {os.environ['PYSPARK_PYTHON']}")
        print(f"PYSPARK_DRIVER_PY  : {os.environ['PYSPARK_DRIVER_PYTHON']}")

        SPARK_TMP_DIR.mkdir(parents=True, exist_ok=True)
        WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)

        print_section("2. Starting SparkSession")
        spark = (
            SparkSession.builder
            .appName("ClaimLens-SmokeTest")
            .master("local[*]")
            .config("spark.driver.memory", "6g")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "true")
            .config("spark.local.dir", str(SPARK_TMP_DIR.resolve()))
            .config("spark.sql.warehouse.dir", str(WAREHOUSE_DIR.resolve().as_uri()))
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark version      : {spark.version}")
        print(f"Spark Web UI URL   : {spark.sparkContext.uiWebUrl}")

        print_section("3. Verifying 8 Raw CSV Files")
        print(f"{'File':<42} {'Bytes':>12} {'MiB':>8} {'Rows':>10} {'ExpRows':>10} {'Cols':>5} {'ExpCols':>7} {'Status':>9}")
        print("-" * 110)

        for filename, exp_rows, exp_cols in EXPECTED_FILES:
            csv_path = RAW_DIR / filename
            if not csv_path.is_file():
                print(f"{filename:<42} {'MISSING':>12} {'-':>8} {'-':>10} {exp_rows:>10,} {'-':>5} {exp_cols:>7} {'MISMATCH':>9}")
                failures.append(f"Missing raw CSV file: {csv_path}")
                continue

            size_bytes = csv_path.stat().st_size
            size_mib = size_bytes / (1024 * 1024)
            df_csv = spark.read.option("header", "true").option("inferSchema", "false").csv(str(csv_path))
            actual_rows = df_csv.count()
            actual_cols = len(df_csv.columns)
            status = "OK" if (actual_rows == exp_rows and actual_cols == exp_cols) else "MISMATCH"
            if status != "OK":
                failures.append(
                    f"CSV mismatch for {filename}: got ({actual_rows} rows, {actual_cols} cols), "
                    f"expected ({exp_rows} rows, {exp_cols} cols)."
                )
            print(
                f"{filename:<42} {size_bytes:>12,} {size_mib:>8.2f} "
                f"{actual_rows:>10,} {exp_rows:>10,} {actual_cols:>5} {exp_cols:>7} {status:>9}"
            )

        print_section("4. Python Worker Round-Trip Test")
        worker_result = spark.sparkContext.parallelize([1, 2, 3]).map(lambda x: x * 2).collect()
        print(f"Worker result      : {worker_result}")
        if worker_result != [2, 4, 6]:
            failures.append(f"Python worker round-trip mismatch: expected [2, 4, 6], got {worker_result}")
        else:
            print("Worker status      : PASS")

        print_section("5. Parquet (Snappy) Write & Read Smoke Test")
        schema = T.StructType(
            [
                T.StructField("state_code", T.StringType(), nullable=False),
                T.StructField("claim_amount", T.DoubleType(), nullable=False),
                T.StructField("claim_count", T.IntegerType(), nullable=False),
                T.StructField("service_date", T.DateType(), nullable=False),
            ]
        )
        sample_rows = [
            ("067", 1250.50, 3, dt.date(2009, 1, 15)),
            ("001", 480.00, 1, dt.date(2009, 2, 20)),
            ("010", 3920.75, 5, dt.date(2009, 3, 5)),
            ("004", 210.25, 2, dt.date(2009, 4, 10)),
            ("050", 980.00, 4, dt.date(2009, 5, 25)),
        ]
        df_test = spark.createDataFrame(sample_rows, schema=schema)
        df_test.write.mode("overwrite").option("compression", "snappy").parquet(str(PARQUET_TMP_DIR))

        parquet_files = sorted(PARQUET_TMP_DIR.glob("*.parquet"))
        print(f"Parquet part files : {[p.name for p in parquet_files]}")
        if not parquet_files:
            failures.append(f"No .parquet files written to {PARQUET_TMP_DIR}")

        df_read = spark.read.parquet(str(PARQUET_TMP_DIR))
        read_count = df_read.count()
        read_dtype = dict(df_read.dtypes).get("state_code")
        state_codes = [row["state_code"] for row in df_read.select("state_code").collect()]
        leading_zero_preserved = "067" in state_codes and read_dtype == "string"

        print(f"Written row count  : {len(sample_rows)}")
        print(f"Read row count     : {read_count}")
        print(f"state_code dtype   : {read_dtype}")
        print(f"state_code values  : {sorted(state_codes)}")
        print(f"Leading zero '067' : {'PRESERVED' if leading_zero_preserved else 'LOST'}")

        if read_count != len(sample_rows):
            failures.append(f"Parquet row count mismatch: expected {len(sample_rows)}, got {read_count}")
        if not leading_zero_preserved:
            failures.append(
                f"Leading zero check failed: dtype={read_dtype}, values={state_codes}"
            )

    except Exception as exc:
        failures.append(f"Unhandled exception: {type(exc).__name__}: {exc}")
        print("\n--- TRACEBACK ---")
        traceback.print_exc()
    finally:
        if spark is not None:
            print_section("6. Stopping SparkSession & Cleaning Temp Directories")
            try:
                spark.stop()
                print("SparkSession stopped cleanly.")
            except Exception as exc:
                failures.append(f"Error stopping SparkSession: {exc}")

        for tmp_dir in (PARQUET_TMP_DIR, SPARK_TMP_DIR):
            cleanup_warnings = cleanup_dir(tmp_dir)
            if cleanup_warnings:
                for msg in cleanup_warnings:
                    print(f"WARNING: {msg}")
            else:
                print(f"Cleaned            : {tmp_dir} (exists={tmp_dir.exists()})")

    print_section("FINAL SUMMARY")
    if failures:
        print("STAGE 1 SMOKE TEST: FAIL")
        for idx, reason in enumerate(failures, start=1):
            print(f"  {idx}. {reason}")
        return 1

    print("STAGE 1 SMOKE TEST: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Stage 2: Strict raw ingestion, PySpark veracity audit, and Silver Layer Parquet build.

Outputs:
  - data/silver/providers_labels.parquet
  - data/silver/beneficiaries_clean.parquet
  - data/silver/claims_enriched.parquet (partitioned by dataset_split)
  - outputs/metrics/veracity_summary.json
  - outputs/metrics/veracity_missingness.csv
  - outputs/metrics/stage2_ingest_runtime.json

All terminology remains neutral: PotentialFraud is mapped to historic_audit_flag
and monetary fields are reported in generic monetary units.
"""

from __future__ import annotations

import csv
import ctypes
import json
import os
import platform
import shutil
import sys
import time
import traceback
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from config import (
    AUDIT_ONLY_COLUMNS,
    CHRONIC_COND_MAP,
    METRICS_DIR,
    MONETARY_UNIT_LABEL,
    NULL_LIKE_TOKENS,
    PROJECT_ROOT,
    RANDOM_SEED,
    RAW_DIR,
    RAW_FILES,
    REFERENCE_AGE_DATE,
    SILVER_DIR,
    SPARK_TMP_DIR,
    TARGET_COL,
    TARGET_NOTE,
    TARGET_SOURCE_COL,
    build_spark,
    bytes_to_mib,
    dir_size_bytes,
)


EXPECTED_COUNTS: dict[str, tuple[int, int]] = {
    "train_labels": (5_410, 2),
    "test_labels": (1_353, 1),
    "train_bene": (138_556, 25),
    "test_bene": (63_968, 25),
    "train_ip": (40_474, 30),
    "test_ip": (9_551, 30),
    "train_op": (517_737, 27),
    "test_op": (125_841, 27),
}

EXPECTED_SILVER_ROWS: dict[str, int] = {
    "providers_labels": 6_763,
    "beneficiaries_clean": 202_524,
    "claims_enriched": 693_603,
}

DIAG_COLS: list[str] = [f"ClmDiagnosisCode_{i}" for i in range(1, 11)]
PROC_COLS_ALL: list[str] = [f"ClmProcedureCode_{i}" for i in range(1, 7)]
PROC_COLS_KEPT: list[str] = [f"ClmProcedureCode_{i}" for i in range(1, 6)]

CLAIM_STRING_COLS: list[str] = [
    "Provider",
    "BeneID",
    "ClaimID",
    "AttendingPhysician",
    "OperatingPhysician",
    "OtherPhysician",
    "ClmAdmitDiagnosisCode",
    "DiagnosisGroupCode",
    *DIAG_COLS,
    *PROC_COLS_ALL,
]
BENE_STRING_COLS: list[str] = [
    "BeneID",
    "State",
    "County",
    "Gender",
    "Race",
    "RenalDiseaseIndicator",
]
CLAIM_DATE_COLS: list[str] = ["ClaimStartDt", "ClaimEndDt", "AdmissionDt", "DischargeDt"]
BENE_DATE_COLS: list[str] = ["DOB", "DOD"]
CLAIM_DOUBLE_COLS: list[str] = ["InscClaimAmtReimbursed", "DeductibleAmtPaid"]
BENE_DOUBLE_COLS: list[str] = [
    "IPAnnualReimbursementAmt",
    "IPAnnualDeductibleAmt",
    "OPAnnualReimbursementAmt",
    "OPAnnualDeductibleAmt",
]
BENE_INT_COLS: list[str] = ["NoOfMonths_PartACov", "NoOfMonths_PartBCov"]


def get_system_memory_gib() -> float | None:
    """Query total physical RAM on Windows via ctypes without extra packages."""
    try:
        if os.name == "nt":
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            stat = MEMORYSTATUSEX()
            stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat)):
                return round(stat.ullTotalPhys / (1024 ** 3), 2)
    except Exception:
        return None
    return None


def safe_round(val: Any, digits: int = 4) -> float | None:
    if val is None:
        return None
    return round(float(val), digits)


def read_raw_csv(spark: SparkSession, alias: str) -> tuple[DataFrame, int, list[dict[str, Any]], dict[str, dict[str, int]]]:
    """Read raw CSV strictly as strings (inferSchema=False), detect literal null tokens, and normalize them to NULL."""
    csv_path = RAW_DIR / RAW_FILES[alias]
    if not csv_path.is_file():
        raise FileNotFoundError(f"Missing raw CSV: {csv_path}")

    size_bytes = csv_path.stat().st_size
    df_raw = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .option("nullValue", "")
        .option("emptyValue", "")
        .csv(str(csv_path))
    )

    sample_rows = [row.asDict() for row in df_raw.limit(3).collect()]

    # Trim whitespace first, then count literal null-like tokens BEFORE replacing them.
    trimmed_cols = [F.trim(F.col(c)).alias(c) for c in df_raw.columns]
    df_trimmed = df_raw.select(*trimmed_cols)

    token_exprs = []
    for c in df_trimmed.columns:
        for tok in NULL_LIKE_TOKENS:
            safe_tok = tok.replace("/", "_SLASH_")
            token_exprs.append(
                F.sum(F.when(F.col(c) == F.lit(tok), 1).otherwise(0)).alias(f"{c}__TOK__{safe_tok}")
            )
    tok_row = df_trimmed.agg(*token_exprs).collect()[0].asDict()

    token_counts: dict[str, dict[str, int]] = {}
    for c in df_trimmed.columns:
        col_hits: dict[str, int] = {}
        for tok in NULL_LIKE_TOKENS:
            safe_tok = tok.replace("/", "_SLASH_")
            cnt = int(tok_row[f"{c}__TOK__{safe_tok}"] or 0)
            if cnt > 0:
                col_hits[tok] = cnt
        if col_hits:
            token_counts[c] = col_hits

    norm_cols = [
        F.when(F.col(c).isin(*NULL_LIKE_TOKENS), F.lit(None).cast(T.StringType()))
        .otherwise(F.col(c))
        .alias(c)
        for c in df_trimmed.columns
    ]
    df_norm = df_trimmed.select(*norm_cols)
    return df_norm, size_bytes, sample_rows, token_counts


def cast_and_check_table(
    df_norm: DataFrame,
    alias: str,
) -> tuple[DataFrame, dict[str, Any]]:
    """Apply explicit schemas without inferSchema and record parse failures/domain anomalies."""
    cast_issues: dict[str, int] = {}
    domain_checks: dict[str, Any] = {}
    exprs_check = []

    df = df_norm
    present_cols = set(df.columns)

    date_cols = [c for c in (BENE_DATE_COLS + CLAIM_DATE_COLS) if c in present_cols]
    double_cols = [c for c in (BENE_DOUBLE_COLS + CLAIM_DOUBLE_COLS) if c in present_cols]
    int_cols = [c for c in BENE_INT_COLS if c in present_cols]

    for c in date_cols:
        parsed = F.to_date(F.col(c), "yyyy-MM-dd")
        exprs_check.append(
            F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_date__{c}")
        )
        df = df.withColumn(c, parsed)

    for c in double_cols:
        parsed = F.col(c).cast(T.DoubleType())
        exprs_check.append(
            F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_double__{c}")
        )
        df = df.withColumn(c, parsed)

    for c in int_cols:
        parsed = F.col(c).cast(T.IntegerType())
        exprs_check.append(
            F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_int__{c}")
        )
        df = df.withColumn(c, parsed)

    # Check target values before mapping.
    if TARGET_SOURCE_COL in present_cols:
        raw_target_dist = {
            str(r[TARGET_SOURCE_COL]): int(r["count"])
            for r in df.groupBy(TARGET_SOURCE_COL).count().collect()
        }
        domain_checks["raw_PotentialFraud_dist"] = raw_target_dist
        unexpected_target = sorted(k for k in raw_target_dist if k not in {"Yes", "No"})
        domain_checks["unexpected_PotentialFraud_values"] = unexpected_target
        df = (
            df.withColumn(
                TARGET_COL,
                F.when(F.col(TARGET_SOURCE_COL) == "Yes", F.lit(1).cast(T.IntegerType()))
                .when(F.col(TARGET_SOURCE_COL) == "No", F.lit(0).cast(T.IntegerType()))
                .otherwise(F.lit(None).cast(T.IntegerType())),
            )
            .drop(TARGET_SOURCE_COL)
        )
    elif alias == "test_labels":
        df = df.withColumn(TARGET_COL, F.lit(None).cast(T.IntegerType()))

    # Check RenalDiseaseIndicator and chronic conditions before mapping.
    if "RenalDiseaseIndicator" in present_cols:
        renal_dist = {
            str(r["RenalDiseaseIndicator"]): int(r["count"])
            for r in df.groupBy("RenalDiseaseIndicator").count().collect()
        }
        domain_checks["raw_RenalDiseaseIndicator_dist"] = renal_dist
        domain_checks["unexpected_RenalDiseaseIndicator_values"] = sorted(
            k for k in renal_dist if k not in {"Y", "0"}
        )
        df = df.withColumn(
            "renal_flag",
            F.when(F.col("RenalDiseaseIndicator") == "Y", F.lit(1).cast(T.IntegerType()))
            .when(F.col("RenalDiseaseIndicator") == "0", F.lit(0).cast(T.IntegerType()))
            .otherwise(F.lit(None).cast(T.IntegerType())),
        )

    chronic_raw_present = [c for c in CHRONIC_COND_MAP if c in present_cols]
    if chronic_raw_present:
        chronic_audit: dict[str, Any] = {}
        all_valid = True
        for orig_col in chronic_raw_present:
            new_col = CHRONIC_COND_MAP[orig_col]
            dist = {
                str(r[orig_col]): int(r["count"])
                for r in df.groupBy(orig_col).count().collect()
            }
            unexpected = sorted(k for k in dist if k not in {"1", "2"})
            if unexpected:
                all_valid = False
            chronic_audit[orig_col] = {
                "mapped_to": new_col,
                "raw_dist": dist,
                "unexpected_values": unexpected,
            }
            df = df.withColumn(
                new_col,
                F.when(F.col(orig_col) == "1", F.lit(1).cast(T.IntegerType()))
                .when(F.col(orig_col) == "2", F.lit(0).cast(T.IntegerType()))
                .otherwise(F.lit(None).cast(T.IntegerType())),
            ).drop(orig_col)
        domain_checks["chronic_conditions_only_1_and_2"] = all_valid
        domain_checks["chronic_conditions_detail"] = chronic_audit

    # Enforce explicit StringType on IDs, codes, and categorical code columns.
    for c in (CLAIM_STRING_COLS + BENE_STRING_COLS):
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast(T.StringType()))

    # Evaluate cast error counts on the original normalized string frame before overwriting.
    if exprs_check:
        raw_check_exprs = []
        for c in date_cols:
            parsed = F.to_date(F.col(c), "yyyy-MM-dd")
            raw_check_exprs.append(
                F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_date__{c}")
            )
        for c in double_cols:
            parsed = F.col(c).cast(T.DoubleType())
            raw_check_exprs.append(
                F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_double__{c}")
            )
        for c in int_cols:
            parsed = F.col(c).cast(T.IntegerType())
            raw_check_exprs.append(
                F.sum(F.when(F.col(c).isNotNull() & parsed.isNull(), 1).otherwise(0)).alias(f"bad_int__{c}")
            )
        check_row = df_norm.agg(*raw_check_exprs).collect()[0].asDict()
        cast_issues = {k: int(v or 0) for k, v in check_row.items() if int(v or 0) > 0}

    return df, {"cast_issues": cast_issues, "domain_checks": domain_checks}


def compute_missingness_rows(
    df_norm: DataFrame,
    alias: str,
    row_count: int,
    missingness_notes_ctx: dict[str, Any],
) -> list[dict[str, Any]]:
    """Compute null counts/percentages across every column of a raw normalized table in one Spark pass."""
    null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df_norm.columns]
    null_row = df_norm.agg(*null_exprs).collect()[0].asDict()

    rows: list[dict[str, Any]] = []
    for col_name in df_norm.columns:
        null_cnt = int(null_row[col_name] or 0)
        null_pct = round((null_cnt / row_count) * 100.0, 4) if row_count > 0 else 0.0
        missingness_notes_ctx[(alias, col_name)] = (null_cnt, null_pct)

        note = ""
        if col_name == "DOD":
            note = "Normal: alive / no death date recorded"
        elif col_name == "ClmProcedureCode_6":
            note = "DROP_DOCUMENTED (100% null across all 4 claim tables)"
        elif col_name == "ClmProcedureCode_5":
            if "op" in alias:
                note = "RETAINED_FOR_PROC_COUNT (100% null in OP, ultra-sparse in IP)"
            else:
                note = "RETAINED_FOR_PROC_COUNT (ultra-sparse in IP, counted in proc_code_count)"
        elif col_name == "Race":
            note = "EXCLUDE_FROM_ML_FEATURES (audit/provenance only; M14 risk)"
        elif col_name == "PotentialFraud":
            note = "Mapped to historic_audit_flag ('Yes'->1, 'No'->0; historical audit signal)"
        elif col_name == "ClmDiagnosisCode_1" and "op" in alias:
            note = "Missing primary diagnosis code in OP; tracked via missing_diag1_flag"
        elif col_name == "ClmAdmitDiagnosisCode" and "op" in alias:
            note = "Expected high missingness for OP claims without admission diagnosis"
        elif col_name == "DeductibleAmtPaid" and "ip" in alias:
            note = "Missing IP deductible; tracked via ip_deductible_is_missing"
        elif col_name in ("OperatingPhysician", "OtherPhysician"):
            note = "Optional physician role; tracked via has_operating_phys / has_other_phys"
        elif col_name in CHRONIC_COND_MAP:
            note = f"Mapped to {CHRONIC_COND_MAP[col_name]} (1->1, 2->0)"
        elif col_name == "RenalDiseaseIndicator":
            note = "Also encoded as renal_flag ('Y'->1, '0'->0)"
        elif col_name == "DiagnosisGroupCode":
            note = "DRG code preserved as StringType (leading zeros retained)"

        rows.append(
            {
                "table_name": alias,
                "column_name": col_name,
                "row_count": row_count,
                "null_count": null_cnt,
                "null_pct": null_pct,
                "note": note,
            }
        )
    return rows


def compute_numeric_stats(df: DataFrame, col_name: str, include_sum: bool = False) -> dict[str, Any]:
    """Compute anomalies and descriptive statistics for a numeric column."""
    agg_exprs = [
        F.count(F.col(col_name)).alias("non_null_count"),
        F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias("null_count"),
        F.sum(F.when(F.col(col_name) < 0, 1).otherwise(0)).alias("neg_count"),
        F.sum(F.when(F.col(col_name) == 0, 1).otherwise(0)).alias("zero_count"),
        F.min(F.col(col_name)).alias("min_val"),
        F.mean(F.col(col_name)).alias("mean_val"),
        F.max(F.col(col_name)).alias("max_val"),
        F.stddev_samp(F.col(col_name)).alias("std_val"),
    ]
    if include_sum:
        agg_exprs.append(F.sum(F.col(col_name)).alias("sum_val"))

    r = df.agg(*agg_exprs).collect()[0].asDict()
    non_null_count = int(r["non_null_count"] or 0)
    median_val = None
    if non_null_count > 0:
        q = df.filter(F.col(col_name).isNotNull()).approxQuantile(col_name, [0.5], 0.0001)
        median_val = safe_round(q[0], 4) if q else None

    out: dict[str, Any] = {
        "non_null_count": non_null_count,
        "null_count": int(r["null_count"] or 0),
        "neg_count": int(r["neg_count"] or 0),
        "zero_count": int(r["zero_count"] or 0),
        "min": safe_round(r["min_val"], 4),
        "median": median_val,
        "mean": safe_round(r["mean_val"], 4),
        "max": safe_round(r["max_val"], 4),
        "std": safe_round(r["std_val"], 4),
    }
    if include_sum:
        out["total_sum"] = safe_round(r["sum_val"], 2)
        out["unit"] = MONETARY_UNIT_LABEL
    return out


def compute_duration_stats(df: DataFrame, expr_col: str) -> dict[str, Any]:
    non_null = df.filter(F.col(expr_col).isNotNull())
    r = non_null.agg(
        F.count("*").alias("cnt"),
        F.min(expr_col).alias("min_v"),
        F.mean(expr_col).alias("mean_v"),
        F.max(expr_col).alias("max_v"),
    ).collect()[0].asDict()
    cnt = int(r["cnt"] or 0)
    median_v = None
    if cnt > 0:
        q = non_null.select(F.col(expr_col).cast(T.DoubleType()).alias("_d")).approxQuantile("_d", [0.5], 0.0001)
        median_v = safe_round(q[0], 2) if q else None
    return {
        "non_null_count": cnt,
        "min": int(r["min_v"]) if r["min_v"] is not None else None,
        "median": median_v,
        "mean": safe_round(r["mean_v"], 4),
        "max": int(r["max_v"]) if r["max_v"] is not None else None,
    }


def compute_pk_dups(df: DataFrame, pk_col: str) -> tuple[int, int]:
    """Return (distinct_pk_count, duplicate_extra_rows)."""
    stats = df.agg(
        F.count("*").alias("total_rows"),
        F.countDistinct(pk_col).alias("distinct_pk"),
    ).collect()[0].asDict()
    total_rows = int(stats["total_rows"])
    distinct_pk = int(stats["distinct_pk"])
    return distinct_pk, total_rows - distinct_pk


def compute_full_row_dups(df: DataFrame) -> int:
    total = df.count()
    distinct_cnt = df.dropDuplicates().count()
    return total - distinct_cnt


def compute_overlap_count(df_a: DataFrame, df_b: DataFrame, key_col: str) -> int:
    return (
        df_a.select(key_col).distinct()
        .join(df_b.select(key_col).distinct(), on=key_col, how="inner")
        .count()
    )


def compute_orphan_count(child_df: DataFrame, parent_df: DataFrame, key_col: str) -> int:
    return (
        child_df.select(key_col).distinct()
        .join(parent_df.select(key_col).distinct(), on=key_col, how="left_anti")
        .count()
    )


def build_clean_claims_split(df_ip: DataFrame, df_op: DataFrame, split_name: str) -> DataFrame:
    """Safely union IP and OP for a single split using unionByName(allowMissingColumns=True)."""
    ip_tagged = df_ip.withColumn("claim_type", F.lit("IP")).withColumn("dataset_split", F.lit(split_name))
    op_tagged = df_op.withColumn("claim_type", F.lit("OP")).withColumn("dataset_split", F.lit(split_name))
    return ip_tagged.unionByName(op_tagged, allowMissingColumns=True)


def add_claim_derived_cols(df_claims: DataFrame) -> DataFrame:
    """Drop ClmProcedureCode_6 (documented) and add claim-level derived veracity/audit columns."""
    if "ClmProcedureCode_6" in df_claims.columns:
        df_claims = df_claims.drop("ClmProcedureCode_6")

    diag_non_null_expr = None
    for c in DIAG_COLS:
        term = F.when(F.col(c).isNotNull(), F.lit(1)).otherwise(F.lit(0))
        diag_non_null_expr = term if diag_non_null_expr is None else (diag_non_null_expr + term)

    proc_non_null_expr = None
    for c in PROC_COLS_KEPT:
        term = F.when(F.col(c).isNotNull(), F.lit(1)).otherwise(F.lit(0))
        proc_non_null_expr = term if proc_non_null_expr is None else (proc_non_null_expr + term)

    dup_win = Window.partitionBy(
        "dataset_split",
        "BeneID",
        "Provider",
        "ClaimStartDt",
        "ClaimEndDt",
        "InscClaimAmtReimbursed",
    )

    return (
        df_claims
        .withColumn("claim_duration_days", F.datediff(F.col("ClaimEndDt"), F.col("ClaimStartDt")).cast(T.IntegerType()))
        .withColumn(
            "los_days",
            F.when(F.col("claim_type") == "IP", F.datediff(F.col("DischargeDt"), F.col("AdmissionDt")))
            .otherwise(F.lit(None))
            .cast(T.IntegerType()),
        )
        .withColumn(
            "ip_deductible_is_missing",
            F.when((F.col("claim_type") == "IP") & F.col("DeductibleAmtPaid").isNull(), F.lit(1))
            .otherwise(F.lit(0))
            .cast(T.IntegerType()),
        )
        .withColumn(
            "zero_reimb_flag",
            F.when(F.col("InscClaimAmtReimbursed") == 0, F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn("diag_code_count", diag_non_null_expr.cast(T.IntegerType()))
        .withColumn("proc_code_count", proc_non_null_expr.cast(T.IntegerType()))
        .withColumn(
            "missing_diag1_flag",
            F.when(F.col("ClmDiagnosisCode_1").isNull(), F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn(
            "admit_claim_dt_mismatch",
            F.when(
                (F.col("claim_type") == "IP")
                & F.col("AdmissionDt").isNotNull()
                & F.col("ClaimStartDt").isNotNull()
                & (F.col("AdmissionDt") != F.col("ClaimStartDt")),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(T.IntegerType()),
        )
        .withColumn(
            "discharge_claim_dt_mismatch",
            F.when(
                (F.col("claim_type") == "IP")
                & F.col("DischargeDt").isNotNull()
                & F.col("ClaimEndDt").isNotNull()
                & (F.col("DischargeDt") != F.col("ClaimEndDt")),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(T.IntegerType()),
        )
        .withColumn(
            "is_dup_event_pattern",
            F.when(F.count("*").over(dup_win) > 1, F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn(
            "has_operating_phys",
            F.when(F.col("OperatingPhysician").isNotNull(), F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn(
            "has_other_phys",
            F.when(F.col("OtherPhysician").isNotNull(), F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn("claim_year_month", F.trunc(F.col("ClaimStartDt"), "month"))
    )


def add_bene_derived_cols(df_bene: DataFrame, split_name: str) -> DataFrame:
    """Add beneficiary-level derived columns without dropping negative annual amounts."""
    chronic_cols = list(CHRONIC_COND_MAP.values())
    chronic_sum_expr = None
    for c in chronic_cols:
        term = F.coalesce(F.col(c), F.lit(0))
        chronic_sum_expr = term if chronic_sum_expr is None else (chronic_sum_expr + term)

    return (
        df_bene
        .withColumn("dataset_split", F.lit(split_name))
        .withColumn(
            "approx_age_2009",
            F.round(F.datediff(F.to_date(F.lit(REFERENCE_AGE_DATE)), F.col("DOB")) / F.lit(365.25), 2),
        )
        .withColumn(
            "has_death_record",
            F.when(F.col("DOD").isNotNull(), F.lit(1)).otherwise(F.lit(0)).cast(T.IntegerType()),
        )
        .withColumn("chronic_cond_count", chronic_sum_expr.cast(T.IntegerType()))
        .withColumn(
            "has_neg_annual_amt",
            F.when(
                (F.col("IPAnnualReimbursementAmt") < 0) | (F.col("OPAnnualReimbursementAmt") < 0),
                F.lit(1),
            )
            .otherwise(F.lit(0))
            .cast(T.IntegerType()),
        )
    )


def list_parquet_parts(base_dir: Path) -> list[dict[str, Any]]:
    parts: list[dict[str, Any]] = []
    for p in sorted(base_dir.rglob("*.parquet")):
        rel = str(p.relative_to(PROJECT_ROOT)).replace("\\", "/")
        parts.append({"path": rel, "bytes": p.stat().st_size, "mib": bytes_to_mib(p.stat().st_size)})
    return parts


def main() -> int:
    t_total_start = time.perf_counter()
    spark: SparkSession | None = None
    failures: list[str] = []
    cached_dfs: list[DataFrame] = []

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    SILVER_DIR.mkdir(parents=True, exist_ok=True)

    try:
        spark = build_spark("ClaimLens-Stage2-IngestVeracity", driver_memory="6g", shuffle_partitions="8")
        print(f"Project root   : {PROJECT_ROOT}")
        print(f"Spark version  : {spark.version}")
        print(f"Spark Web UI   : {spark.sparkContext.uiWebUrl}")
        print(f"Python version : {sys.version.split()[0]} ({sys.executable})")

        # ------------------------------------------------------------------
        # STAGE A: STRICT RAW INGESTION
        # ------------------------------------------------------------------
        t_ingest_start = time.perf_counter()
        print("\n=== [A] Strict Raw Ingestion (inferSchema=False, mode=FAILFAST) ===")

        norm_dfs: dict[str, DataFrame] = {}
        clean_dfs: dict[str, DataFrame] = {}
        file_inventory: dict[str, Any] = {}
        cast_and_domain_report: dict[str, Any] = {}
        sample_records: dict[str, list[dict[str, Any]]] = {}
        literal_null_token_hits: dict[str, dict[str, dict[str, int]]] = {}
        total_raw_bytes = 0
        total_raw_rows = 0

        for alias in RAW_FILES:
            df_norm, size_bytes, samples, tok_hits = read_raw_csv(spark, alias)
            df_norm = df_norm.cache()
            cached_dfs.append(df_norm)
            row_cnt = df_norm.count()
            col_cnt = len(df_norm.columns)

            exp_rows, exp_cols = EXPECTED_COUNTS[alias]
            if row_cnt != exp_rows or col_cnt != exp_cols:
                failures.append(
                    f"Raw schema/row mismatch for {alias}: got ({row_cnt}, {col_cnt}), expected ({exp_rows}, {exp_cols})"
                )

            df_clean, cd_report = cast_and_check_table(df_norm, alias)
            df_clean = df_clean.cache()
            cached_dfs.append(df_clean)
            _ = df_clean.count()  # materialize cache

            if cd_report["cast_issues"]:
                failures.append(f"Unexpected cast parse failures in {alias}: {cd_report['cast_issues']}")

            norm_dfs[alias] = df_norm
            clean_dfs[alias] = df_clean
            sample_records[alias] = samples
            literal_null_token_hits[alias] = tok_hits
            cast_and_domain_report[alias] = cd_report

            total_raw_bytes += size_bytes
            total_raw_rows += row_cnt
            file_inventory[alias] = {
                "filename": RAW_FILES[alias],
                "bytes": size_bytes,
                "mib": bytes_to_mib(size_bytes),
                "rows": row_cnt,
                "cols": col_cnt,
                "expected_rows": exp_rows,
                "expected_cols": exp_cols,
                "status": "OK" if (row_cnt == exp_rows and col_cnt == exp_cols) else "MISMATCH",
            }
            print(
                f"  {alias:<13} | {RAW_FILES[alias]:<42} | {row_cnt:>7,} rows | {col_cnt:>2} cols | "
                f"{bytes_to_mib(size_bytes):>7.2f} MiB | cast_issues={len(cd_report['cast_issues'])}"
            )

        t_ingest_sec = round(time.perf_counter() - t_ingest_start, 3)

        # ------------------------------------------------------------------
        # STAGE B & C: VERACITY AUDIT
        # ------------------------------------------------------------------
        t_audit_start = time.perf_counter()
        print("\n=== [B/C] Running Comprehensive PySpark Veracity Audit ===")

        # 1. Missingness across all 8 tables
        missingness_rows: list[dict[str, Any]] = []
        missingness_lookup: dict[tuple[str, str], tuple[int, float]] = {}
        for alias in RAW_FILES:
            row_cnt = file_inventory[alias]["rows"]
            missingness_rows.extend(compute_missingness_rows(norm_dfs[alias], alias, row_cnt, missingness_lookup))

        missingness_csv_path = METRICS_DIR / "veracity_missingness.csv"
        with missingness_csv_path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(
                f, fieldnames=["table_name", "column_name", "row_count", "null_count", "null_pct", "note"]
            )
            writer.writeheader()
            writer.writerows(missingness_rows)

        # Verify ClmProcedureCode_6 is 100% null across all 4 claim tables
        proc6_null_pcts = {
            a: missingness_lookup[(a, "ClmProcedureCode_6")][1]
            for a in ("train_ip", "test_ip", "train_op", "test_op")
        }
        proc5_null_pcts = {
            a: missingness_lookup[(a, "ClmProcedureCode_5")][1]
            for a in ("train_ip", "test_ip", "train_op", "test_op")
        }
        diag1_op_null = {
            a: {"null_count": missingness_lookup[(a, "ClmDiagnosisCode_1")][0], "null_pct": missingness_lookup[(a, "ClmDiagnosisCode_1")][1]}
            for a in ("train_op", "test_op")
        }
        admit_diag_op_null = {
            a: {"null_count": missingness_lookup[(a, "ClmAdmitDiagnosisCode")][0], "null_pct": missingness_lookup[(a, "ClmAdmitDiagnosisCode")][1]}
            for a in ("train_op", "test_op")
        }
        ip_deductible_null = {
            a: {"null_count": missingness_lookup[(a, "DeductibleAmtPaid")][0], "null_pct": missingness_lookup[(a, "DeductibleAmtPaid")][1]}
            for a in ("train_ip", "test_ip")
        }

        # 2. Duplicates: full row & PK
        pk_map = {
            "train_labels": "Provider",
            "test_labels": "Provider",
            "train_bene": "BeneID",
            "test_bene": "BeneID",
            "train_ip": "ClaimID",
            "test_ip": "ClaimID",
            "train_op": "ClaimID",
            "test_op": "ClaimID",
        }
        duplicate_checks: dict[str, Any] = {}
        for alias, pk_col in pk_map.items():
            full_dups = compute_full_row_dups(norm_dfs[alias])
            distinct_pk, pk_dups = compute_pk_dups(norm_dfs[alias], pk_col)
            duplicate_checks[alias] = {
                "pk_column": pk_col,
                "row_count": file_inventory[alias]["rows"],
                "distinct_pk": distinct_pk,
                "pk_duplicate_extra_rows": pk_dups,
                "full_row_duplicate_extra_rows": full_dups,
            }

        # Union IP+OP per split safely for relational checks & claim-level audit
        train_claims_union = build_clean_claims_split(clean_dfs["train_ip"], clean_dfs["train_op"], "train").cache()
        test_claims_union = build_clean_claims_split(clean_dfs["test_ip"], clean_dfs["test_op"], "test").cache()
        cached_dfs.extend([train_claims_union, test_claims_union])

        # 3. Relational integrity & split overlap
        train_bene_df = clean_dfs["train_bene"]
        test_bene_df = clean_dfs["test_bene"]
        train_lbl_df = clean_dfs["train_labels"]
        test_lbl_df = clean_dfs["test_labels"]

        bene_overlap_keys = (
            train_bene_df.select("BeneID").distinct()
            .join(test_bene_df.select("BeneID").distinct(), on="BeneID", how="inner")
            .cache()
        )
        cached_dfs.append(bene_overlap_keys)
        bene_overlap_count = bene_overlap_keys.count()
        test_bene_distinct = duplicate_checks["test_bene"]["distinct_pk"]
        train_bene_distinct = duplicate_checks["train_bene"]["distinct_pk"]
        combined_bene_unique = (
            train_bene_df.select("BeneID").union(test_bene_df.select("BeneID")).distinct().count()
        )

        # Attribute differences across overlapping BeneIDs (null-safe inequality)
        bene_compare_cols = [c for c in train_bene_df.columns if c != "BeneID"]
        tr_ov = train_bene_df.join(bene_overlap_keys, on="BeneID", how="inner").alias("tr")
        te_ov = test_bene_df.join(bene_overlap_keys, on="BeneID", how="inner").alias("te")
        ov_joined = tr_ov.join(te_ov, on="BeneID", how="inner")
        diff_exprs = [
            F.sum(F.when(~F.col(f"tr.{c}").eqNullSafe(F.col(f"te.{c}")), 1).otherwise(0)).alias(c)
            for c in bene_compare_cols
        ]
        diff_row = ov_joined.agg(*diff_exprs).collect()[0].asDict()
        bene_overlap_attr_diffs = {c: int(diff_row[c] or 0) for c in bene_compare_cols}
        bene_overlap_any_diff_cols = {k: v for k, v in bene_overlap_attr_diffs.items() if v > 0}

        relational_integrity = {
            "orphan_providers_in_train_claims_vs_train_labels": compute_orphan_count(train_claims_union, train_lbl_df, "Provider"),
            "orphan_providers_in_test_claims_vs_test_labels": compute_orphan_count(test_claims_union, test_lbl_df, "Provider"),
            "orphan_bene_in_train_claims_vs_train_bene": compute_orphan_count(train_claims_union, train_bene_df, "BeneID"),
            "orphan_bene_in_test_claims_vs_test_bene": compute_orphan_count(test_claims_union, test_bene_df, "BeneID"),
            "train_bene_without_claims": compute_orphan_count(train_bene_df, train_claims_union, "BeneID"),
            "test_bene_without_claims": compute_orphan_count(test_bene_df, test_claims_union, "BeneID"),
            "train_providers_without_claims": compute_orphan_count(train_lbl_df, train_claims_union, "Provider"),
            "test_providers_without_claims": compute_orphan_count(test_lbl_df, test_claims_union, "Provider"),
            "provider_overlap_train_vs_test": compute_overlap_count(train_lbl_df, test_lbl_df, "Provider"),
            "claimid_overlap_train_ip_vs_op": compute_overlap_count(clean_dfs["train_ip"], clean_dfs["train_op"], "ClaimID"),
            "claimid_overlap_test_ip_vs_op": compute_overlap_count(clean_dfs["test_ip"], clean_dfs["test_op"], "ClaimID"),
            "claimid_overlap_train_vs_test": compute_overlap_count(train_claims_union, test_claims_union, "ClaimID"),
            "bene_overlap_train_vs_test": {
                "overlap_count": bene_overlap_count,
                "train_bene_unique": train_bene_distinct,
                "test_bene_unique": test_bene_distinct,
                "pct_of_test_bene": round((bene_overlap_count / test_bene_distinct) * 100.0, 4) if test_bene_distinct else 0.0,
                "combined_unique_bene_train_union_test": combined_bene_unique,
                "attribute_diff_counts_all_cols": bene_overlap_attr_diffs,
                "attribute_diff_counts_nonzero_only": bene_overlap_any_diff_cols,
            },
        }

        # 4. DeductibleAmtPaid non-null stats in IP & null rate by historic_audit_flag in Train_IP
        ip_deductible_nonnull_stats = {
            "train_ip": compute_numeric_stats(clean_dfs["train_ip"], "DeductibleAmtPaid"),
            "test_ip": compute_numeric_stats(clean_dfs["test_ip"], "DeductibleAmtPaid"),
        }
        train_ip_with_flag = clean_dfs["train_ip"].join(
            train_lbl_df.select("Provider", TARGET_COL), on="Provider", how="left"
        )
        ded_null_by_flag_rows = (
            train_ip_with_flag
            .groupBy(TARGET_COL)
            .agg(
                F.count("*").alias("n_claims"),
                F.sum(F.when(F.col("DeductibleAmtPaid").isNull(), 1).otherwise(0)).alias("n_null"),
            )
            .orderBy(TARGET_COL)
            .collect()
        )
        deductible_null_rate_train_ip_by_flag = [
            {
                TARGET_COL: int(r[TARGET_COL]) if r[TARGET_COL] is not None else None,
                "n_claims": int(r["n_claims"]),
                "n_null": int(r["n_null"]),
                "null_pct": round((int(r["n_null"]) / int(r["n_claims"])) * 100.0, 4),
            }
            for r in ded_null_by_flag_rows
        ]

        # 5. Medical code types & categorical anomalies
        drg_leading_zero: dict[str, Any] = {}
        for a in ("train_ip", "test_ip"):
            df_ip = clean_dfs[a]
            lz_cnt = df_ip.filter(F.col("DiagnosisGroupCode").startswith("0")).count()
            has_067 = df_ip.filter(F.col("DiagnosisGroupCode") == "067").count()
            samples_lz = [
                r["DiagnosisGroupCode"]
                for r in df_ip.filter(F.col("DiagnosisGroupCode").startswith("0")).select("DiagnosisGroupCode").distinct().orderBy("DiagnosisGroupCode").limit(10).collect()
            ]
            drg_leading_zero[a] = {
                "leading_zero_row_count": lz_cnt,
                "count_exact_067": has_067,
                "sample_leading_zero_codes": samples_lz,
            }

        diag1_alpha_counts: dict[str, Any] = {}
        for a in ("train_ip", "test_ip", "train_op", "test_op"):
            df_c = clean_dfs[a]
            alpha_cnt = df_c.filter(F.col("ClmDiagnosisCode_1").rlike("[A-Za-z]")).count()
            samples_alpha = [
                r["ClmDiagnosisCode_1"]
                for r in df_c.filter(F.col("ClmDiagnosisCode_1").rlike("[A-Za-z]")).select("ClmDiagnosisCode_1").distinct().orderBy("ClmDiagnosisCode_1").limit(10).collect()
            ]
            diag1_alpha_counts[a] = {"alpha_row_count": alpha_cnt, "sample_codes": samples_alpha}

        bene_cat_checks: dict[str, Any] = {}
        for a in ("train_bene", "test_bene"):
            df_b = clean_dfs[a]
            raw_states = sorted(
                [r["State"] for r in df_b.select("State").distinct().collect() if r["State"] is not None],
                key=lambda s: int(s) if s.isdigit() else 9999,
            )
            state_ints = {int(s) for s in raw_states if s.isdigit()}
            missing_1_to_54 = sorted(set(range(1, 55)) - state_ints)
            county_distinct = df_b.select("County").distinct().count()
            state_county_pairs = df_b.select("State", "County").distinct().count()
            gender_dist = {
                str(r["Gender"]): int(r["count"])
                for r in df_b.groupBy("Gender").count().orderBy("Gender").collect()
            }
            race_dist = {
                str(r["Race"]): int(r["count"])
                for r in df_b.groupBy("Race").count().orderBy("Race").collect()
            }
            bene_cat_checks[a] = {
                "state_distinct_count": len(raw_states),
                "state_codes": raw_states,
                "missing_state_codes_in_1_to_54": missing_1_to_54,
                "county_distinct_count": county_distinct,
                "state_county_pair_distinct_count": state_county_pairs,
                "gender_dist": gender_dist,
                "race_dist_audit_only": race_dist,
                "race_policy": AUDIT_ONLY_COLUMNS["Race"],
                "renal_indicator_raw_dist": cast_and_domain_report[a]["domain_checks"]["raw_RenalDiseaseIndicator_dist"],
                "renal_indicator_unexpected": cast_and_domain_report[a]["domain_checks"]["unexpected_RenalDiseaseIndicator_values"],
                "chronic_conditions_only_1_and_2": cast_and_domain_report[a]["domain_checks"]["chronic_conditions_only_1_and_2"],
                "chronic_conditions_detail": cast_and_domain_report[a]["domain_checks"]["chronic_conditions_detail"],
            }

        # Check procedure codes 1..5 for any float ".0" artifacts or non-digit characters
        proc_format_anomalies: dict[str, dict[str, int]] = {}
        for a in ("train_ip", "test_ip", "train_op", "test_op"):
            df_c = clean_dfs[a]
            anoms: dict[str, int] = {}
            for pcol in PROC_COLS_KEPT:
                cnt_nondigit = df_c.filter(F.col(pcol).isNotNull() & (~F.col(pcol).rlike("^[0-9]+$"))).count()
                if cnt_nondigit > 0:
                    anoms[pcol] = cnt_nondigit
            proc_format_anomalies[a] = anoms

        # 6. Numeric anomalies
        bene_numeric_audit = {
            a: {
                "IPAnnualReimbursementAmt": compute_numeric_stats(clean_dfs[a], "IPAnnualReimbursementAmt", include_sum=True),
                "OPAnnualReimbursementAmt": compute_numeric_stats(clean_dfs[a], "OPAnnualReimbursementAmt", include_sum=True),
            }
            for a in ("train_bene", "test_bene")
        }
        claim_numeric_audit = {
            a: {
                "InscClaimAmtReimbursed": compute_numeric_stats(clean_dfs[a], "InscClaimAmtReimbursed", include_sum=True),
                "DeductibleAmtPaid": compute_numeric_stats(clean_dfs[a], "DeductibleAmtPaid", include_sum=True),
            }
            for a in ("train_ip", "test_ip", "train_op", "test_op")
        }

        # 7. Date consistency & duration statistics
        date_ranges: dict[str, dict[str, dict[str, str | None]]] = {}
        bene_date_checks: dict[str, Any] = {}
        for a in ("train_bene", "test_bene"):
            df_b = clean_dfs[a]
            r = df_b.agg(
                F.min("DOB").alias("dob_min"),
                F.max("DOB").alias("dob_max"),
                F.min("DOD").alias("dod_min"),
                F.max("DOD").alias("dod_max"),
                F.sum(F.when(F.col("DOD").isNotNull() & (F.col("DOD") < F.col("DOB")), 1).otherwise(0)).alias("dod_lt_dob"),
            ).collect()[0].asDict()
            date_ranges[a] = {
                "DOB": {"min": str(r["dob_min"]) if r["dob_min"] else None, "max": str(r["dob_max"]) if r["dob_max"] else None},
                "DOD": {"min": str(r["dod_min"]) if r["dod_min"] else None, "max": str(r["dod_max"]) if r["dod_max"] else None},
            }
            bene_date_checks[a] = {"dod_before_dob": int(r["dod_lt_dob"] or 0)}

        claim_date_checks: dict[str, Any] = {}
        for split_name, claims_df, bene_df in (
            ("train", train_claims_union, train_bene_df),
            ("test", test_claims_union, test_bene_df),
        ):
            r = claims_df.agg(
                F.min("ClaimStartDt").alias("cs_min"),
                F.max("ClaimStartDt").alias("cs_max"),
                F.min("ClaimEndDt").alias("ce_min"),
                F.max("ClaimEndDt").alias("ce_max"),
                F.min("AdmissionDt").alias("ad_min"),
                F.max("AdmissionDt").alias("ad_max"),
                F.min("DischargeDt").alias("dc_min"),
                F.max("DischargeDt").alias("dc_max"),
                F.sum(F.when(F.col("ClaimEndDt") < F.col("ClaimStartDt"), 1).otherwise(0)).alias("ce_lt_cs"),
                F.sum(F.when((F.col("claim_type") == "IP") & (F.col("DischargeDt") < F.col("AdmissionDt")), 1).otherwise(0)).alias("dc_lt_ad"),
                F.sum(F.when((F.col("claim_type") == "IP") & (F.col("AdmissionDt") != F.col("ClaimStartDt")), 1).otherwise(0)).alias("ad_ne_cs"),
                F.sum(F.when((F.col("claim_type") == "IP") & (F.col("DischargeDt") != F.col("ClaimEndDt")), 1).otherwise(0)).alias("dc_ne_ce"),
            ).collect()[0].asDict()

            date_ranges[f"{split_name}_claims"] = {
                "ClaimStartDt": {"min": str(r["cs_min"]) if r["cs_min"] else None, "max": str(r["cs_max"]) if r["cs_max"] else None},
                "ClaimEndDt": {"min": str(r["ce_min"]) if r["ce_min"] else None, "max": str(r["ce_max"]) if r["ce_max"] else None},
                "AdmissionDt": {"min": str(r["ad_min"]) if r["ad_min"] else None, "max": str(r["ad_max"]) if r["ad_max"] else None},
                "DischargeDt": {"min": str(r["dc_min"]) if r["dc_min"] else None, "max": str(r["dc_max"]) if r["dc_max"] else None},
            }

            c_with_dod = claims_df.join(bene_df.select("BeneID", "DOD"), on="BeneID", how="left")
            dod_cmp = c_with_dod.agg(
                F.sum(F.when(F.col("DOD").isNotNull() & (F.col("ClaimStartDt") > F.col("DOD")), 1).otherwise(0)).alias("cs_gt_dod"),
                F.sum(F.when(F.col("DOD").isNotNull() & (F.col("ClaimEndDt") > F.col("DOD")), 1).otherwise(0)).alias("ce_gt_dod"),
            ).collect()[0].asDict()

            dur_all = claims_df.withColumn("claim_duration_days", F.datediff("ClaimEndDt", "ClaimStartDt"))
            dur_ip = claims_df.filter(F.col("claim_type") == "IP").withColumn("claim_duration_days", F.datediff("ClaimEndDt", "ClaimStartDt")).withColumn("los_days", F.datediff("DischargeDt", "AdmissionDt"))
            dur_op = claims_df.filter(F.col("claim_type") == "OP").withColumn("claim_duration_days", F.datediff("ClaimEndDt", "ClaimStartDt"))

            claim_date_checks[split_name] = {
                "claim_end_before_start": int(r["ce_lt_cs"] or 0),
                "discharge_before_admission_ip": int(r["dc_lt_ad"] or 0),
                "admission_ne_claim_start_ip": int(r["ad_ne_cs"] or 0),
                "discharge_ne_claim_end_ip": int(r["dc_ne_ce"] or 0),
                "claim_start_after_dod": int(dod_cmp["cs_gt_dod"] or 0),
                "claim_end_after_dod": int(dod_cmp["ce_gt_dod"] or 0),
                "claim_duration_days_all": compute_duration_stats(dur_all, "claim_duration_days"),
                "claim_duration_days_ip": compute_duration_stats(dur_ip, "claim_duration_days"),
                "claim_duration_days_op": compute_duration_stats(dur_op, "claim_duration_days"),
                "los_days_ip": compute_duration_stats(dur_ip, "los_days"),
            }

        # 8. Non-ID duplicate service patterns
        dup_service_patterns: dict[str, Any] = {}
        for split_name, claims_df in (("train", train_claims_union), ("test", test_claims_union)):
            grp_dup = (
                claims_df
                .groupBy("dataset_split", "BeneID", "Provider", "ClaimStartDt", "ClaimEndDt", "InscClaimAmtReimbursed")
                .count()
                .filter(F.col("count") > 1)
                .agg(
                    F.count("*").alias("dup_event_groups"),
                    F.sum(F.col("count") - F.lit(1)).alias("dup_event_extra_rows"),
                    F.sum(F.col("count")).alias("dup_event_flagged_rows"),
                )
                .collect()[0]
                .asDict()
            )
            dup_service_patterns[split_name] = {
                "grouping_keys": [
                    "dataset_split",
                    "BeneID",
                    "Provider",
                    "ClaimStartDt",
                    "ClaimEndDt",
                    "InscClaimAmtReimbursed",
                ],
                "dup_event_groups": int(grp_dup["dup_event_groups"] or 0),
                "dup_event_extra_rows": int(grp_dup["dup_event_extra_rows"] or 0),
                "dup_event_flagged_rows": int(grp_dup["dup_event_flagged_rows"] or 0),
            }

        # 9. Target distribution & structural imbalance
        lbl_dist_rows = train_lbl_df.groupBy(TARGET_COL).count().orderBy(TARGET_COL).collect()
        train_provider_total = sum(int(r["count"]) for r in lbl_dist_rows)
        provider_flag_dist = {
            str(int(r[TARGET_COL])): {
                "count": int(r["count"]),
                "pct": round((int(r["count"]) / train_provider_total) * 100.0, 4),
            }
            for r in lbl_dist_rows
        }

        train_claims_lbl = train_claims_union.join(train_lbl_df.select("Provider", TARGET_COL), on="Provider", how="left")
        reimb_share_rows = (
            train_claims_lbl
            .groupBy(TARGET_COL)
            .agg(
                F.count("*").alias("n_claims"),
                F.sum("InscClaimAmtReimbursed").alias("total_reimb"),
            )
            .orderBy(TARGET_COL)
            .collect()
        )
        tot_tr_claims = sum(int(r["n_claims"]) for r in reimb_share_rows)
        tot_tr_reimb = sum(float(r["total_reimb"] or 0.0) for r in reimb_share_rows)
        claim_and_reimb_share_by_flag = {
            str(int(r[TARGET_COL])): {
                "n_claims": int(r["n_claims"]),
                "pct_claims": round((int(r["n_claims"]) / tot_tr_claims) * 100.0, 4),
                "total_reimb": safe_round(r["total_reimb"], 2),
                "pct_total_reimb": round((float(r["total_reimb"] or 0.0) / tot_tr_reimb) * 100.0, 4),
                "unit": MONETARY_UNIT_LABEL,
            }
            for r in reimb_share_rows
        }

        ip_op_share: dict[str, Any] = {}
        for split_name, claims_df in (("train", train_claims_union), ("test", test_claims_union)):
            rows_io = (
                claims_df.groupBy("claim_type")
                .agg(F.count("*").alias("n_claims"), F.sum("InscClaimAmtReimbursed").alias("total_reimb"))
                .orderBy("claim_type")
                .collect()
            )
            tot_c = sum(int(r["n_claims"]) for r in rows_io)
            tot_r = sum(float(r["total_reimb"] or 0.0) for r in rows_io)
            ip_op_share[split_name] = {
                r["claim_type"]: {
                    "n_claims": int(r["n_claims"]),
                    "pct_claims": round((int(r["n_claims"]) / tot_c) * 100.0, 4),
                    "total_reimb": safe_round(r["total_reimb"], 2),
                    "pct_total_reimb": round((float(r["total_reimb"] or 0.0) / tot_r) * 100.0, 4),
                    "unit": MONETARY_UNIT_LABEL,
                }
                for r in rows_io
            }

        # Provider-level aggregation for service_type and volume_bin breakdowns (Train)
        prov_agg_train = (
            train_claims_union
            .groupBy("Provider")
            .agg(
                F.count("*").alias("n_claims"),
                F.sum(F.when(F.col("claim_type") == "IP", 1).otherwise(0)).alias("n_ip"),
                F.sum(F.when(F.col("claim_type") == "OP", 1).otherwise(0)).alias("n_op"),
                F.sum("InscClaimAmtReimbursed").alias("total_reimb"),
            )
            .join(train_lbl_df.select("Provider", TARGET_COL), on="Provider", how="right")
            .fillna({"n_claims": 0, "n_ip": 0, "n_op": 0, "total_reimb": 0.0})
            .withColumn(
                "service_type",
                F.when((F.col("n_ip") > 0) & (F.col("n_op") > 0), F.lit("Both"))
                .when(F.col("n_ip") > 0, F.lit("IP_only"))
                .when(F.col("n_op") > 0, F.lit("OP_only"))
                .otherwise(F.lit("No_claims")),
            )
            .withColumn(
                "volume_bin",
                F.when(F.col("n_claims") <= 10, F.lit("1-10"))
                .when(F.col("n_claims") <= 50, F.lit("11-50"))
                .when(F.col("n_claims") <= 200, F.lit("51-200"))
                .when(F.col("n_claims") <= 1000, F.lit("201-1000"))
                .otherwise(F.lit(">1000")),
            )
        )

        service_type_rows = (
            prov_agg_train.groupBy("service_type")
            .agg(
                F.count("*").alias("n_providers"),
                F.sum(TARGET_COL).alias("n_flag_1"),
                F.avg("total_reimb").alias("avg_total_reimb"),
                F.sum("total_reimb").alias("sum_total_reimb"),
            )
            .orderBy("service_type")
            .collect()
        )
        breakdown_service_type = [
            {
                "service_type": r["service_type"],
                "n_providers": int(r["n_providers"]),
                "n_flag_1": int(r["n_flag_1"] or 0),
                "pct_flag_1": round((int(r["n_flag_1"] or 0) / int(r["n_providers"])) * 100.0, 4),
                "avg_total_reimb": safe_round(r["avg_total_reimb"], 2),
                "sum_total_reimb": safe_round(r["sum_total_reimb"], 2),
                "unit": MONETARY_UNIT_LABEL,
            }
            for r in service_type_rows
        ]

        vol_order = {"1-10": 1, "11-50": 2, "51-200": 3, "201-1000": 4, ">1000": 5}
        volume_bin_rows = (
            prov_agg_train.groupBy("volume_bin")
            .agg(
                F.count("*").alias("n_providers"),
                F.sum(TARGET_COL).alias("n_flag_1"),
                F.avg("total_reimb").alias("avg_total_reimb"),
            )
            .collect()
        )
        breakdown_volume_bin = sorted(
            [
                {
                    "volume_bin": r["volume_bin"],
                    "n_providers": int(r["n_providers"]),
                    "n_flag_1": int(r["n_flag_1"] or 0),
                    "pct_flag_1": round((int(r["n_flag_1"] or 0) / int(r["n_providers"])) * 100.0, 4),
                    "avg_total_reimb": safe_round(r["avg_total_reimb"], 2),
                    "unit": MONETARY_UNIT_LABEL,
                }
                for r in volume_bin_rows
            ],
            key=lambda x: vol_order.get(x["volume_bin"], 99),
        )

        veracity_summary: dict[str, Any] = {
            "project": "ClaimLens",
            "stage": "Stage 2 - Strict Raw Ingestion, Veracity Audit & Silver Layer",
            "random_seed": RANDOM_SEED,
            "reference_age_date": REFERENCE_AGE_DATE,
            "monetary_unit_label": MONETARY_UNIT_LABEL,
            "target_mapping": {
                "source_column": TARGET_SOURCE_COL,
                "silver_column": TARGET_COL,
                "mapping": {"Yes": 1, "No": 0, "test": None},
                "note": TARGET_NOTE,
            },
            "chronic_condition_mapping": CHRONIC_COND_MAP,
            "audit_only_columns": AUDIT_ONLY_COLUMNS,
            "file_inventory": file_inventory,
            "raw_totals": {
                "file_count": len(RAW_FILES),
                "total_rows": total_raw_rows,
                "total_bytes": total_raw_bytes,
                "total_mib": bytes_to_mib(total_raw_bytes),
            },
            "sample_raw_rows": sample_records,
            "literal_null_tokens_detected_before_cast": literal_null_token_hits,
            "cast_and_domain_checks": cast_and_domain_report,
            "duplicate_checks": duplicate_checks,
            "relational_integrity_and_overlap": relational_integrity,
            "key_missingness_highlights": {
                "ClmProcedureCode_6_null_pct": proc6_null_pcts,
                "ClmProcedureCode_6_action": "DROP_DOCUMENTED" if all(v == 100.0 for v in proc6_null_pcts.values()) else "REVIEW",
                "ClmProcedureCode_5_null_pct": proc5_null_pcts,
                "ClmProcedureCode_5_action": "RETAINED_FOR_PROC_COUNT",
                "ClmDiagnosisCode_1_null_op": diag1_op_null,
                "ClmAdmitDiagnosisCode_null_op": admit_diag_op_null,
                "DeductibleAmtPaid_null_ip": ip_deductible_null,
                "DeductibleAmtPaid_nonnull_stats_ip": ip_deductible_nonnull_stats,
                "DeductibleAmtPaid_null_rate_train_ip_by_flag": deductible_null_rate_train_ip_by_flag,
            },
            "medical_code_and_categorical_checks": {
                "DiagnosisGroupCode_leading_zero_ip": drg_leading_zero,
                "ClmDiagnosisCode_1_alphanumeric": diag1_alpha_counts,
                "ClmProcedureCode_1_to_5_nondigit_counts": proc_format_anomalies,
                "beneficiary_categorical_checks": bene_cat_checks,
            },
            "numeric_anomalies": {
                "beneficiary_annual_amounts": bene_numeric_audit,
                "claim_amounts": claim_numeric_audit,
            },
            "date_consistency": {
                "date_ranges": date_ranges,
                "beneficiary_checks": bene_date_checks,
                "claim_checks": claim_date_checks,
            },
            "duplicate_service_patterns_non_id": dup_service_patterns,
            "target_distribution_and_imbalance": {
                "train_provider_flag_dist": provider_flag_dist,
                "train_claim_and_reimb_share_by_flag": claim_and_reimb_share_by_flag,
                "ip_vs_op_share": ip_op_share,
                "train_breakdown_by_service_type": breakdown_service_type,
                "train_breakdown_by_volume_bin": breakdown_volume_bin,
            },
        }

        veracity_json_path = METRICS_DIR / "veracity_summary.json"
        with veracity_json_path.open("w", encoding="utf-8") as f:
            json.dump(veracity_summary, f, indent=2)

        t_audit_sec = round(time.perf_counter() - t_audit_start, 3)
        print(f"  Veracity JSON written : {veracity_json_path}")
        print(f"  Missingness CSV       : {missingness_csv_path} ({len(missingness_rows)} rows)")

        # ------------------------------------------------------------------
        # STAGE D: TRANSFORM & WRITE SILVER LAYER PARQUET (SNAPPY)
        # ------------------------------------------------------------------
        t_write_start = time.perf_counter()
        print("\n=== [D] Transforming & Writing Silver Layer Parquet (Snappy) ===")

        # 1. providers_labels.parquet
        providers_labels_silver = (
            train_lbl_df.withColumn("dataset_split", F.lit("train"))
            .unionByName(test_lbl_df.withColumn("dataset_split", F.lit("test")))
            .withColumn("original_target_note", F.lit(TARGET_NOTE))
            .select("Provider", "dataset_split", TARGET_COL, "original_target_note")
        )

        # 2. beneficiaries_clean.parquet
        train_bene_silver = add_bene_derived_cols(train_bene_df, "train")
        test_bene_silver = add_bene_derived_cols(test_bene_df, "test")
        bene_silver = train_bene_silver.unionByName(test_bene_silver)

        # 3. claims_enriched.parquet (ANTI-LEAKAGE split-isolated beneficiary join)
        train_bene_for_join = train_bene_silver.drop("dataset_split")
        test_bene_for_join = test_bene_silver.drop("dataset_split")

        train_claims_enriched = (
            add_claim_derived_cols(train_claims_union)
            .join(train_bene_for_join, on="BeneID", how="left")
            .join(train_lbl_df.select("Provider", TARGET_COL), on="Provider", how="left")
        )
        test_claims_enriched = (
            add_claim_derived_cols(test_claims_union)
            .join(test_bene_for_join, on="BeneID", how="left")
            .withColumn(TARGET_COL, F.lit(None).cast(T.IntegerType()))
        )
        claims_silver = train_claims_enriched.unionByName(test_claims_enriched)

        # Verify leading-zero count in Train_IP & Test_IP right before write
        pre_write_lz_train_ip = drg_leading_zero["train_ip"]["leading_zero_row_count"]
        pre_write_lz_test_ip = drg_leading_zero["test_ip"]["leading_zero_row_count"]

        providers_path = SILVER_DIR / "providers_labels.parquet"
        bene_path = SILVER_DIR / "beneficiaries_clean.parquet"
        claims_path = SILVER_DIR / "claims_enriched.parquet"

        providers_labels_silver.coalesce(1).write.mode("overwrite").option("compression", "snappy").parquet(str(providers_path))
        bene_silver.coalesce(2).write.mode("overwrite").option("compression", "snappy").parquet(str(bene_path))
        claims_silver.write.mode("overwrite").option("compression", "snappy").partitionBy("dataset_split").parquet(str(claims_path))

        t_write_sec = round(time.perf_counter() - t_write_start, 3)

        # Free caches before read-back verification so read-back truly hits disk.
        for cdf in cached_dfs:
            cdf.unpersist()
        cached_dfs.clear()

        # ------------------------------------------------------------------
        # VERIFY READ-BACK & BENCHMARK VOLUME/VELOCITY
        # ------------------------------------------------------------------
        t_verify_start = time.perf_counter()
        print("\n=== [E] Verifying Silver Layer Read-Back & Disk Footprint ===")

        rb_providers = spark.read.parquet(str(providers_path))
        rb_bene = spark.read.parquet(str(bene_path))
        rb_claims = spark.read.parquet(str(claims_path))

        rb_counts = {
            "providers_labels": rb_providers.count(),
            "beneficiaries_clean": rb_bene.count(),
            "claims_enriched": rb_claims.count(),
        }
        for name, exp in EXPECTED_SILVER_ROWS.items():
            if rb_counts[name] != exp:
                failures.append(f"Silver read-back row mismatch for {name}: got {rb_counts[name]}, expected {exp}")

        post_write_lz_train_ip = rb_claims.filter(
            (F.col("dataset_split") == "train")
            & (F.col("claim_type") == "IP")
            & F.col("DiagnosisGroupCode").startswith("0")
        ).count()
        post_write_lz_test_ip = rb_claims.filter(
            (F.col("dataset_split") == "test")
            & (F.col("claim_type") == "IP")
            & F.col("DiagnosisGroupCode").startswith("0")
        ).count()
        post_write_067_train_ip = rb_claims.filter(
            (F.col("dataset_split") == "train")
            & (F.col("claim_type") == "IP")
            & (F.col("DiagnosisGroupCode") == "067")
        ).count()

        if post_write_lz_train_ip != pre_write_lz_train_ip:
            failures.append(
                f"Train_IP leading-zero DiagnosisGroupCode count mismatch: pre={pre_write_lz_train_ip}, post={post_write_lz_train_ip}"
            )
        if post_write_lz_test_ip != pre_write_lz_test_ip:
            failures.append(
                f"Test_IP leading-zero DiagnosisGroupCode count mismatch: pre={pre_write_lz_test_ip}, post={post_write_lz_test_ip}"
            )

        proc6_absent = "ClmProcedureCode_6" not in rb_claims.columns
        proc5_present = "ClmProcedureCode_5" in rb_claims.columns
        if not proc6_absent:
            failures.append("ClmProcedureCode_6 was NOT dropped from claims_enriched.parquet!")
        if not proc5_present:
            failures.append("ClmProcedureCode_5 is missing from claims_enriched.parquet!")

        drg_dtype = dict(rb_claims.dtypes).get("DiagnosisGroupCode")
        if drg_dtype != "string":
            failures.append(f"DiagnosisGroupCode dtype in Parquet is {drg_dtype}, expected 'string'")

        test_nonnull_target = rb_claims.filter(
            (F.col("dataset_split") == "test") & F.col(TARGET_COL).isNotNull()
        ).count()
        if test_nonnull_target > 0:
            failures.append(f"Leakage check failed: {test_nonnull_target} test claim rows have non-null {TARGET_COL}!")

        temp_dirs_left = [str(p) for p in SILVER_DIR.rglob("_temporary") if p.is_dir()]
        if temp_dirs_left:
            failures.append(f"Leftover _temporary directories found under data/silver/: {temp_dirs_left}")

        silver_sizes = {
            "providers_labels.parquet": dir_size_bytes(providers_path),
            "beneficiaries_clean.parquet": dir_size_bytes(bene_path),
            "claims_enriched.parquet": dir_size_bytes(claims_path),
        }
        total_silver_bytes = sum(silver_sizes.values())
        compression_ratio = round(total_raw_bytes / total_silver_bytes, 4) if total_silver_bytes > 0 else None
        space_saved_pct = (
            round((1.0 - (total_silver_bytes / total_raw_bytes)) * 100.0, 2) if total_raw_bytes > 0 else None
        )

        t_verify_sec = round(time.perf_counter() - t_verify_start, 3)
        total_runtime_sec = round(time.perf_counter() - t_total_start, 3)

        runtime_report: dict[str, Any] = {
            "stage": "Stage 2 - Ingest, Veracity Audit & Silver Parquet",
            "status": "FAIL" if failures else "PASS",
            "spark_version": spark.version,
            "python_version": sys.version.split()[0],
            "project_root": str(PROJECT_ROOT),
            "hardware_note": {
                "os": f"{platform.system()} {platform.release()}",
                "logical_cpu_cores": os.cpu_count(),
                "total_ram_gib": get_system_memory_gib(),
                "ram_nominal": "16 GB nominal (HP Victus 15)",
            },
            "timings_sec": {
                "ingest_raw": t_ingest_sec,
                "veracity_audit": t_audit_sec,
                "transform_and_write_silver": t_write_sec,
                "verify_readback": t_verify_sec,
                "total_stage2_runtime_sec": total_runtime_sec,
            },
            "velocity": {
                "claims_rows": rb_counts["claims_enriched"],
                "all_rows": total_raw_rows,
                "claims_rows_per_sec_total_runtime": round(rb_counts["claims_enriched"] / total_runtime_sec, 2),
                "all_rows_per_sec_total_runtime": round(total_raw_rows / total_runtime_sec, 2),
                "claims_rows_per_sec_write_phase": round(rb_counts["claims_enriched"] / t_write_sec, 2) if t_write_sec > 0 else None,
            },
            "storage_comparison": {
                "raw_csv_total_bytes": total_raw_bytes,
                "raw_csv_total_mib": bytes_to_mib(total_raw_bytes),
                "silver_parquet_total_bytes": total_silver_bytes,
                "silver_parquet_total_mib": bytes_to_mib(total_silver_bytes),
                "raw_to_silver_ratio": compression_ratio,
                "space_saved_pct": space_saved_pct,
                "per_silver_dataset": {
                    k: {"bytes": v, "mib": bytes_to_mib(v)} for k, v in silver_sizes.items()
                },
            },
            "readback_verification": {
                "row_counts": rb_counts,
                "expected_row_counts": EXPECTED_SILVER_ROWS,
                "claims_enriched_column_count": len(rb_claims.columns),
                "beneficiaries_clean_column_count": len(rb_bene.columns),
                "providers_labels_column_count": len(rb_providers.columns),
                "ClmProcedureCode_6_absent": proc6_absent,
                "ClmProcedureCode_5_present": proc5_present,
                "DiagnosisGroupCode_dtype": drg_dtype,
                "train_ip_leading_zero_drg_pre": pre_write_lz_train_ip,
                "train_ip_leading_zero_drg_post": post_write_lz_train_ip,
                "train_ip_exact_067_post": post_write_067_train_ip,
                "test_ip_leading_zero_drg_pre": pre_write_lz_test_ip,
                "test_ip_leading_zero_drg_post": post_write_lz_test_ip,
                "test_nonnull_historic_audit_flag": test_nonnull_target,
                "leftover_temporary_dirs": temp_dirs_left,
            },
            "parquet_part_files": {
                "providers_labels": list_parquet_parts(providers_path),
                "beneficiaries_clean": list_parquet_parts(bene_path),
                "claims_enriched": list_parquet_parts(claims_path),
            },
        }

        runtime_json_path = METRICS_DIR / "stage2_ingest_runtime.json"
        with runtime_json_path.open("w", encoding="utf-8") as f:
            json.dump(runtime_report, f, indent=2)

        print(f"  providers_labels.parquet    : {rb_counts['providers_labels']:,} rows | {bytes_to_mib(silver_sizes['providers_labels.parquet']):.2f} MiB")
        print(f"  beneficiaries_clean.parquet : {rb_counts['beneficiaries_clean']:,} rows | {bytes_to_mib(silver_sizes['beneficiaries_clean.parquet']):.2f} MiB")
        print(f"  claims_enriched.parquet     : {rb_counts['claims_enriched']:,} rows | {bytes_to_mib(silver_sizes['claims_enriched.parquet']):.2f} MiB")
        print(f"  Raw CSV -> Silver Parquet   : {bytes_to_mib(total_raw_bytes):.2f} MiB -> {bytes_to_mib(total_silver_bytes):.2f} MiB ({space_saved_pct}% saved)")
        print(f"  Leading zero DRG (Train_IP) : pre={pre_write_lz_train_ip:,}, post={post_write_lz_train_ip:,} (exact '067'={post_write_067_train_ip:,})")
        print(f"  Leading zero DRG (Test_IP)  : pre={pre_write_lz_test_ip:,}, post={post_write_lz_test_ip:,}")
        print(f"  ClmProcedureCode_6 absent   : {proc6_absent} | ClmProcedureCode_5 present: {proc5_present}")
        print(f"  Runtime JSON written        : {runtime_json_path}")

    except Exception as exc:
        failures.append(f"Unhandled exception: {type(exc).__name__}: {exc}")
        print("\n--- TRACEBACK ---")
        traceback.print_exc()
    finally:
        for cdf in cached_dfs:
            try:
                cdf.unpersist()
            except Exception:
                pass
        if spark is not None:
            try:
                spark.stop()
                print("\nSparkSession stopped cleanly.")
            except Exception as exc:
                failures.append(f"Error stopping SparkSession: {exc}")
        if SPARK_TMP_DIR.exists():
            try:
                shutil.rmtree(SPARK_TMP_DIR)
                print(f"Cleaned: {SPARK_TMP_DIR} (exists={SPARK_TMP_DIR.exists()})")
            except Exception as exc:
                print(f"WARNING: Could not remove {SPARK_TMP_DIR}: {exc}")

    print("\n=== FINAL SUMMARY ===")
    if failures:
        print("STAGE 2 INGEST & VERACITY: FAIL")
        for idx, reason in enumerate(failures, start=1):
            print(f"  {idx}. {reason}")
        return 1

    print("STAGE 2 INGEST & VERACITY: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

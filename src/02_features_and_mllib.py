"""Stage 3: Provider-level feature engineering, PySpark MLlib training (M11),
scikit-learn benchmark, M14 bias/fairness audit, batch scoring, Gold Layer CSV
export (11 files for Power BI Desktop), and diagnostic plots (6 PNGs at 200 DPI).

Strict governance:
  - Does NOT modify data/raw/ or data/silver/.
  - Excludes raw BeneID and Race from all ML features (anti-leakage & M14).
  - Uses neutral audit terminology throughout (historic_audit_flag,
    audit_priority_score, audit_priority_flag, audit_priority_tier,
    monetary units).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import sys
import time
import traceback
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyspark
import sklearn
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from sklearn.ensemble import RandomForestClassifier as SkRandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression as SkLogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.pipeline import Pipeline as SkPipeline
from sklearn.preprocessing import StandardScaler as SkStandardScaler

from config import (
    GOLD_DIR,
    METRICS_DIR,
    MODELS_DIR,
    MONETARY_UNIT_LABEL,
    PLOTS_DIR,
    PROJECT_ROOT,
    RANDOM_SEED,
    RAW_DIR,
    SILVER_DIR,
    SPARK_TMP_DIR,
    TARGET_COL,
    build_spark,
    bytes_to_mib,
    dir_size_bytes,
)


# Group A: 25 ratio/rate/profile features (free of raw claim volume).
RATIO_RATE_FEATURES: list[str] = [
    "ip_claim_ratio",
    "mean_reimb_per_claim",
    "std_reimb_per_claim",
    "max_to_mean_reimb_ratio",
    "mean_deductible_per_claim",
    "mean_claim_duration",
    "mean_los_ip",
    "mean_diag_count",
    "mean_proc_count",
    "missing_diag1_rate",
    "ip_deductible_missing_rate",
    "zero_reimb_rate",
    "dup_event_pattern_rate",
    "admit_claim_mismatch_rate",
    "discharge_claim_mismatch_rate",
    "claims_per_unique_bene",
    "claims_per_attending_phys",
    "unique_diag1_per_claim",
    "mean_patient_age",
    "pct_renal_disease",
    "mean_chronic_count",
    "pct_deceased_bene",
    "pct_neg_annual_amt_bene",
    "pct_has_operating_phys",
    "pct_has_other_phys",
]

# Group B: 7 volume/scale features.
VOLUME_SCALE_FEATURES: list[str] = [
    "n_claims",
    "n_ip_claims",
    "n_op_claims",
    "total_reimb",
    "unique_bene_count",
    "unique_attending_phys",
    "unique_diag1_count",
]

ALL_FEATURES: list[str] = RATIO_RATE_FEATURES + VOLUME_SCALE_FEATURES

# Human-readable neutral signal labels for top_risk_reason.
FEATURE_SIGNAL_LABELS: dict[str, str] = {
    "ip_claim_ratio": "High IP claim ratio",
    "mean_reimb_per_claim": "High mean reimb/claim",
    "std_reimb_per_claim": "High reimb dispersion",
    "max_to_mean_reimb_ratio": "High max/mean reimb spike",
    "mean_deductible_per_claim": "High mean deductible/claim",
    "mean_claim_duration": "Long mean claim duration",
    "mean_los_ip": "Long mean IP stay",
    "mean_diag_count": "High diag code count/claim",
    "mean_proc_count": "High proc code count/claim",
    "missing_diag1_rate": "Elevated missing primary diag rate",
    "ip_deductible_missing_rate": "Elevated IP deductible missing rate",
    "zero_reimb_rate": "Elevated zero-reimb rate",
    "dup_event_pattern_rate": "Elevated duplicate service pattern rate",
    "admit_claim_mismatch_rate": "Elevated admit/claim date mismatch",
    "discharge_claim_mismatch_rate": "Elevated discharge/claim date mismatch",
    "claims_per_unique_bene": "High claims per beneficiary",
    "claims_per_attending_phys": "High claims per attending phys",
    "unique_diag1_per_claim": "High unique primary diag/claim",
    "mean_patient_age": "Older mean patient profile",
    "pct_renal_disease": "Elevated renal condition share",
    "mean_chronic_count": "High mean chronic count",
    "pct_deceased_bene": "Elevated deceased-record share",
    "pct_neg_annual_amt_bene": "Elevated negative annual-amt share",
    "pct_has_operating_phys": "High operating-phys share",
    "pct_has_other_phys": "High other-phys share",
    "n_claims": "High total claim volume",
    "n_ip_claims": "High IP claim volume",
    "n_op_claims": "High OP claim volume",
    "total_reimb": "High total reimbursement",
    "unique_bene_count": "High unique beneficiary count",
    "unique_attending_phys": "High unique attending phys count",
    "unique_diag1_count": "High unique primary diag count",
}

VOLUME_BIN_ORDER: list[str] = ["1-10", "11-50", "51-200", "201-1000", ">1000"]
SERVICE_TYPE_ORDER: list[str] = ["Both", "IP_only", "OP_only"]

# Colorblind-safe palette.
COL_NAVY = "#1B365D"
COL_SLATE = "#5B7C99"
COL_AMBER = "#D97706"
COL_TEAL = "#0F766E"
COL_GRAY = "#94A3B8"


def safe_div(num: float, den: float) -> float | None:
    if den == 0:
        return None
    return float(num) / float(den)


def build_provider_features(spark: SparkSession) -> tuple[DataFrame, float]:
    """Aggregate 693,603 enriched claim rows into 6,763 provider-level rows."""
    t0 = time.perf_counter()

    claims = spark.read.parquet(str(SILVER_DIR / "claims_enriched.parquet"))
    labels = spark.read.parquet(str(SILVER_DIR / "providers_labels.parquet")).select(
        "Provider", "dataset_split", TARGET_COL
    )

    # Primary State per Provider (mode by claim count, tie-break ascending State code).
    state_win = Window.partitionBy("Provider").orderBy(F.col("state_cnt").desc(), F.col("State").asc())
    primary_state = (
        claims.filter(F.col("State").isNotNull())
        .groupBy("Provider", "State")
        .agg(F.count("*").alias("state_cnt"))
        .withColumn("_rn", F.row_number().over(state_win))
        .filter(F.col("_rn") == 1)
        .select("Provider", F.col("State").cast(T.StringType()).alias("primary_state_code"))
    )

    agg = (
        claims.groupBy("Provider")
        .agg(
            F.count("*").cast(T.DoubleType()).alias("n_claims"),
            F.sum(F.when(F.col("claim_type") == "IP", 1).otherwise(0)).cast(T.DoubleType()).alias("n_ip_claims"),
            F.sum(F.when(F.col("claim_type") == "OP", 1).otherwise(0)).cast(T.DoubleType()).alias("n_op_claims"),
            F.sum("InscClaimAmtReimbursed").cast(T.DoubleType()).alias("total_reimb"),
            F.sum(F.when(F.col("claim_type") == "IP", F.col("InscClaimAmtReimbursed")).otherwise(0.0)).cast(T.DoubleType()).alias("ip_reimb_total"),
            F.sum(F.when(F.col("claim_type") == "OP", F.col("InscClaimAmtReimbursed")).otherwise(0.0)).cast(T.DoubleType()).alias("op_reimb_total"),
            F.sum(F.coalesce(F.col("DeductibleAmtPaid"), F.lit(0.0))).cast(T.DoubleType()).alias("total_deductible"),
            F.avg("InscClaimAmtReimbursed").cast(T.DoubleType()).alias("mean_reimb_per_claim"),
            F.stddev_samp("InscClaimAmtReimbursed").cast(T.DoubleType()).alias("_std_reimb_raw"),
            F.max("InscClaimAmtReimbursed").cast(T.DoubleType()).alias("_max_reimb"),
            F.avg(F.coalesce(F.col("DeductibleAmtPaid"), F.lit(0.0))).cast(T.DoubleType()).alias("mean_deductible_per_claim"),
            F.avg(F.col("claim_duration_days").cast(T.DoubleType())).cast(T.DoubleType()).alias("mean_claim_duration"),
            F.avg(F.when(F.col("claim_type") == "IP", F.col("los_days").cast(T.DoubleType()))).cast(T.DoubleType()).alias("_mean_los_ip_raw"),
            F.avg(F.col("diag_code_count").cast(T.DoubleType())).cast(T.DoubleType()).alias("mean_diag_count"),
            F.avg(F.col("proc_code_count").cast(T.DoubleType())).cast(T.DoubleType()).alias("mean_proc_count"),
            F.avg(F.col("missing_diag1_flag").cast(T.DoubleType())).cast(T.DoubleType()).alias("missing_diag1_rate"),
            F.sum(F.when(F.col("claim_type") == "IP", F.col("ip_deductible_is_missing")).otherwise(0)).cast(T.DoubleType()).alias("_ip_ded_miss_cnt"),
            F.avg(F.col("zero_reimb_flag").cast(T.DoubleType())).cast(T.DoubleType()).alias("zero_reimb_rate"),
            F.avg(F.col("is_dup_event_pattern").cast(T.DoubleType())).cast(T.DoubleType()).alias("dup_event_pattern_rate"),
            F.sum(F.when(F.col("claim_type") == "IP", F.col("admit_claim_dt_mismatch")).otherwise(0)).cast(T.DoubleType()).alias("_admit_mm_cnt"),
            F.sum(F.when(F.col("claim_type") == "IP", F.col("discharge_claim_dt_mismatch")).otherwise(0)).cast(T.DoubleType()).alias("_disch_mm_cnt"),
            F.countDistinct("BeneID").cast(T.DoubleType()).alias("unique_bene_count"),
            F.countDistinct("AttendingPhysician").cast(T.DoubleType()).alias("unique_attending_phys"),
            F.countDistinct("ClmDiagnosisCode_1").cast(T.DoubleType()).alias("unique_diag1_count"),
            F.avg(F.col("approx_age_2009").cast(T.DoubleType())).cast(T.DoubleType()).alias("mean_patient_age"),
            F.avg(F.col("renal_flag").cast(T.DoubleType())).cast(T.DoubleType()).alias("pct_renal_disease"),
            F.avg(F.col("chronic_cond_count").cast(T.DoubleType())).cast(T.DoubleType()).alias("mean_chronic_count"),
            F.avg(F.col("has_death_record").cast(T.DoubleType())).cast(T.DoubleType()).alias("pct_deceased_bene"),
            F.avg(F.col("has_neg_annual_amt").cast(T.DoubleType())).cast(T.DoubleType()).alias("pct_neg_annual_amt_bene"),
            F.avg(F.col("has_operating_phys").cast(T.DoubleType())).cast(T.DoubleType()).alias("pct_has_operating_phys"),
            F.avg(F.col("has_other_phys").cast(T.DoubleType())).cast(T.DoubleType()).alias("pct_has_other_phys"),
        )
    )

    df_prov = (
        labels.join(agg, on="Provider", how="left")
        .join(primary_state, on="Provider", how="left")
        .withColumn("ip_claim_ratio", (F.col("n_ip_claims") / F.col("n_claims")).cast(T.DoubleType()))
        .withColumn(
            "std_reimb_per_claim",
            F.when((F.col("n_claims") <= 1) | F.col("_std_reimb_raw").isNull(), F.lit(0.0))
            .otherwise(F.col("_std_reimb_raw"))
            .cast(T.DoubleType()),
        )
        .withColumn(
            "max_to_mean_reimb_ratio",
            F.when(F.col("mean_reimb_per_claim") == 0.0, F.lit(0.0))
            .otherwise(F.col("_max_reimb") / F.col("mean_reimb_per_claim"))
            .cast(T.DoubleType()),
        )
        .withColumn(
            "mean_los_ip",
            F.when(F.col("n_ip_claims") == 0, F.lit(0.0))
            .otherwise(F.coalesce(F.col("_mean_los_ip_raw"), F.lit(0.0)))
            .cast(T.DoubleType()),
        )
        .withColumn(
            "ip_deductible_missing_rate",
            F.when(F.col("n_ip_claims") == 0, F.lit(0.0))
            .otherwise(F.col("_ip_ded_miss_cnt") / F.col("n_ip_claims"))
            .cast(T.DoubleType()),
        )
        .withColumn(
            "admit_claim_mismatch_rate",
            F.when(F.col("n_ip_claims") == 0, F.lit(0.0))
            .otherwise(F.col("_admit_mm_cnt") / F.col("n_ip_claims"))
            .cast(T.DoubleType()),
        )
        .withColumn(
            "discharge_claim_mismatch_rate",
            F.when(F.col("n_ip_claims") == 0, F.lit(0.0))
            .otherwise(F.col("_disch_mm_cnt") / F.col("n_ip_claims"))
            .cast(T.DoubleType()),
        )
        .withColumn("claims_per_unique_bene", (F.col("n_claims") / F.col("unique_bene_count")).cast(T.DoubleType()))
        .withColumn(
            "claims_per_attending_phys",
            F.when(F.col("unique_attending_phys") == 0, F.lit(0.0))
            .otherwise(F.col("n_claims") / F.col("unique_attending_phys"))
            .cast(T.DoubleType()),
        )
        .withColumn("unique_diag1_per_claim", (F.col("unique_diag1_count") / F.col("n_claims")).cast(T.DoubleType()))
        .withColumn(
            "service_type",
            F.when((F.col("n_ip_claims") > 0) & (F.col("n_op_claims") > 0), F.lit("Both"))
            .when(F.col("n_ip_claims") > 0, F.lit("IP_only"))
            .otherwise(F.lit("OP_only")),
        )
        .withColumn(
            "volume_bin",
            F.when(F.col("n_claims") <= 10, F.lit("1-10"))
            .when(F.col("n_claims") <= 50, F.lit("11-50"))
            .when(F.col("n_claims") <= 200, F.lit("51-200"))
            .when(F.col("n_claims") <= 1000, F.lit("201-1000"))
            .otherwise(F.lit(">1000")),
        )
        .select(
            "Provider",
            "dataset_split",
            TARGET_COL,
            "service_type",
            "volume_bin",
            "primary_state_code",
            *RATIO_RATE_FEATURES,
            *VOLUME_SCALE_FEATURES,
            "ip_reimb_total",
            "op_reimb_total",
            "total_deductible",
        )
        .cache()
    )

    total_rows = df_prov.count()
    elapsed_sec = round(time.perf_counter() - t0, 3)

    # Assertions on feature table integrity
    assert total_rows == 6_763, f"Expected 6,763 providers, got {total_rows}"
    distinct_prov = df_prov.select("Provider").distinct().count()
    assert distinct_prov == 6_763, f"Duplicate Provider detected: distinct={distinct_prov}"

    split_counts = {
        r["dataset_split"]: int(r["count"])
        for r in df_prov.groupBy("dataset_split").count().collect()
    }
    assert split_counts.get("train") == 5_410, f"Expected 5,410 train providers, got {split_counts}"
    assert split_counts.get("test") == 1_353, f"Expected 1,353 test providers, got {split_counts}"

    bad_exprs = [
        F.sum(
            F.when(
                F.col(c).isNull() | F.isnan(F.col(c)) | (F.abs(F.col(c)) == F.lit(float("inf"))),
                1,
            ).otherwise(0)
        ).alias(c)
        for c in ALL_FEATURES
    ]
    bad_row = df_prov.agg(*bad_exprs).collect()[0].asDict()
    bad_feats = {k: int(v or 0) for k, v in bad_row.items() if int(v or 0) > 0}
    assert not bad_feats, f"NULL/NaN/Inf detected in provider features: {bad_feats}"

    return df_prov, elapsed_sec


def compute_class_weights(df: DataFrame) -> tuple[dict[int, float], dict[int, int]]:
    counts_rows = df.groupBy(TARGET_COL).count().collect()
    counts = {int(r[TARGET_COL]): int(r["count"]) for r in counts_rows}
    n_total = sum(counts.values())
    weights = {cls: round(n_total / (2.0 * cnt), 6) for cls, cnt in counts.items()}
    return weights, counts


def attach_class_weight(df: DataFrame, weights: dict[int, float]) -> DataFrame:
    return df.withColumn(
        "class_weight",
        F.when(F.col(TARGET_COL) == 1, F.lit(float(weights[1])))
        .when(F.col(TARGET_COL) == 0, F.lit(float(weights[0])))
        .otherwise(F.lit(1.0))
        .cast(T.DoubleType()),
    )


def build_pyspark_pipeline(feature_cols: list[str], model_kind: str) -> Pipeline:
    """Build a reproducible PySpark MLlib Pipeline for the specified feature group and model kind."""
    imp_cols = [f"{c}__imp" for c in feature_cols]
    imputer = Imputer(inputCols=feature_cols, outputCols=imp_cols, strategy="median")
    assembler = VectorAssembler(inputCols=imp_cols, outputCol="raw_features", handleInvalid="error")

    if model_kind == "lr":
        scaler = StandardScaler(
            inputCol="raw_features",
            outputCol="scaled_features",
            withMean=True,
            withStd=True,
        )
        clf = LogisticRegression(
            labelCol=TARGET_COL,
            featuresCol="scaled_features",
            weightCol="class_weight",
            maxIter=100,
            regParam=0.05,
        )
        return Pipeline(stages=[imputer, assembler, scaler, clf])

    if model_kind == "dt":
        clf = DecisionTreeClassifier(
            labelCol=TARGET_COL,
            featuresCol="raw_features",
            weightCol="class_weight",
            maxDepth=6,
            seed=RANDOM_SEED,
        )
        return Pipeline(stages=[imputer, assembler, clf])

    if model_kind == "rf":
        clf = RandomForestClassifier(
            labelCol=TARGET_COL,
            featuresCol="raw_features",
            weightCol="class_weight",
            numTrees=120,
            maxDepth=8,
            seed=RANDOM_SEED,
        )
        return Pipeline(stages=[imputer, assembler, clf])

    raise ValueError(f"Unknown model_kind: {model_kind}")


def evaluate_predictions(
    y_true: np.ndarray,
    y_score: np.ndarray,
    threshold: float = 0.50,
) -> dict[str, Any]:
    y_pred = (y_score >= threshold).astype(int)
    tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
    return {
        "threshold": round(float(threshold), 4),
        "accuracy": round(float(accuracy_score(y_true, y_pred)), 4),
        "precision": round(float(precision_score(y_true, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_true, y_pred, zero_division=0)), 4),
        "f1": round(float(f1_score(y_true, y_pred, zero_division=0)), 4),
        "roc_auc": round(float(roc_auc_score(y_true, y_score)), 4),
        "pr_auc": round(float(average_precision_score(y_true, y_score)), 4),
        "tp": int(tp),
        "fp": int(fp),
        "tn": int(tn),
        "fn": int(fn),
    }


def score_pyspark_to_arrays(model: PipelineModel, df: DataFrame) -> tuple[pd.DataFrame, float]:
    """Run Spark MLlib inference using vector_to_array (no Python UDF) and return ordered Provider/score DataFrame."""
    t0 = time.perf_counter()
    scored = (
        model.transform(df)
        .select(
            "Provider",
            vector_to_array("probability").getItem(1).cast(T.DoubleType()).alias("score"),
        )
        .orderBy("Provider")
        .toPandas()
    )
    elapsed = round(time.perf_counter() - t0, 4)
    return scored, elapsed


def compute_threshold_sweep(
    y_true: np.ndarray,
    y_score: np.ndarray,
    val_reimb: np.ndarray,
) -> tuple[list[dict[str, Any]], float]:
    """Sweep thresholds 0.10..0.90 (step 0.05) and choose t_op maximizing F1 within [0.15, 0.85]."""
    total_reimb = float(np.sum(val_reimb))
    n_total = len(y_true)
    curve: list[dict[str, Any]] = []

    best_f1 = -1.0
    best_t = 0.50

    for i in range(17):
        t = round(0.10 + 0.05 * i, 2)
        y_pred = (y_score >= t).astype(int)
        tn, fp, fn, tp = confusion_matrix(y_true, y_pred, labels=[0, 1]).ravel()
        prec = float(precision_score(y_true, y_pred, zero_division=0))
        rec = float(recall_score(y_true, y_pred, zero_division=0))
        f1 = float(f1_score(y_true, y_pred, zero_division=0))
        n_flagged = int(np.sum(y_pred))
        reimb_flagged = float(np.sum(val_reimb[y_pred == 1]))
        pct_reimb = (reimb_flagged / total_reimb * 100.0) if total_reimb > 0 else 0.0

        curve.append(
            {
                "threshold": t,
                "precision": round(prec, 4),
                "recall": round(rec, 4),
                "f1": round(f1, 4),
                "tp": int(tp),
                "fp": int(fp),
                "tn": int(tn),
                "fn": int(fn),
                "n_flagged": n_flagged,
                "pct_flagged": round((n_flagged / n_total) * 100.0, 4),
                "pct_val_reimb_flagged": round(pct_reimb, 4),
            }
        )

        if 0.15 <= t <= 0.85:
            if (f1 > best_f1) or (math.isclose(f1, best_f1) and abs(t - 0.50) < abs(best_t - 0.50)):
                best_f1 = f1
                best_t = t

    return curve, best_t


def compute_fairness_rows(
    df_val_eval: pd.DataFrame,
    score_col: str,
    threshold: float,
    model_variant: str,
    threshold_mode: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    flagged = (df_val_eval[score_col].to_numpy() >= threshold).astype(int)
    work = df_val_eval.copy()
    work["_pred"] = flagged

    for group_type, group_col, order in (
        ("volume_bin", "volume_bin", VOLUME_BIN_ORDER),
        ("service_type", "service_type", SERVICE_TYPE_ORDER),
    ):
        for gval in order:
            sub = work[work[group_col] == gval]
            if len(sub) == 0:
                continue
            yt = sub[TARGET_COL].to_numpy().astype(int)
            yp = sub["_pred"].to_numpy().astype(int)
            n_prov = int(len(sub))
            n_pos = int(np.sum(yt == 1))
            n_neg = int(np.sum(yt == 0))
            n_flag = int(np.sum(yp == 1))
            tn, fp, fn, tp = confusion_matrix(yt, yp, labels=[0, 1]).ravel()

            tpr = safe_div(int(tp), n_pos)
            fpr = safe_div(int(fp), n_neg)
            prec = safe_div(int(tp), n_flag)
            actual_rate = safe_div(n_pos, n_prov)
            pred_rate = safe_div(n_flag, n_prov)

            rows.append(
                {
                    "model_variant": model_variant,
                    "threshold_mode": threshold_mode,
                    "threshold_value": round(float(threshold), 4),
                    "group_type": group_type,
                    "group_value": gval,
                    "n_providers": n_prov,
                    "n_actual_pos": n_pos,
                    "actual_positive_rate": round(actual_rate, 4) if actual_rate is not None else None,
                    "n_flagged": n_flag,
                    "predicted_flag_rate": round(pred_rate, 4) if pred_rate is not None else None,
                    "tp": int(tp),
                    "fp": int(fp),
                    "tn": int(tn),
                    "fn": int(fn),
                    "tpr_recall": round(tpr, 4) if tpr is not None else None,
                    "fpr": round(fpr, 4) if fpr is not None else None,
                    "precision": round(prec, 4) if prec is not None else None,
                }
            )
    return rows


def assign_tier(score: float, t_op: float, t_med: float) -> str:
    if score >= t_op:
        return "High"
    if score >= t_med:
        return "Medium"
    return "Low"


def build_top_risk_reasons(
    df_all_pd: pd.DataFrame,
    train80_neg_pd: pd.DataFrame,
    tiers: pd.Series,
) -> list[str]:
    """Compute top-2 elevated signals (z >= 1.5 vs train80 class-0 distribution) per provider."""
    means = train80_neg_pd[ALL_FEATURES].mean()
    stds = train80_neg_pd[ALL_FEATURES].std(ddof=1)
    valid_feats = [f for f in ALL_FEATURES if pd.notna(stds[f]) and float(stds[f]) > 1e-12]

    reasons: list[str] = []
    values_mat = df_all_pd[valid_feats].to_numpy(dtype=float)
    mu_vec = means[valid_feats].to_numpy(dtype=float)
    sd_vec = stds[valid_feats].to_numpy(dtype=float)
    z_mat = (values_mat - mu_vec) / sd_vec

    for i in range(len(df_all_pd)):
        if tiers.iloc[i] == "Low":
            reasons.append("No strong elevated signal")
            continue
        z_row = z_mat[i]
        elevated_idx = [j for j in range(len(valid_feats)) if np.isfinite(z_row[j]) and z_row[j] >= 1.5]
        if not elevated_idx:
            reasons.append("No strong elevated signal")
            continue
        elevated_idx.sort(key=lambda j: z_row[j], reverse=True)
        top_labels = [FEATURE_SIGNAL_LABELS[valid_feats[j]] for j in elevated_idx[:2]]
        reasons.append("; ".join(top_labels))
    return reasons


def build_veracity_gold_table(veracity_json: dict[str, Any]) -> pd.DataFrame:
    """Build concise auditor-friendly veracity table from Stage 2 veracity_summary.json."""
    rel = veracity_json["relational_integrity_and_overlap"]
    bene_ov = rel["bene_overlap_train_vs_test"]
    km = veracity_json["key_missingness_highlights"]
    dup_tr = veracity_json["duplicate_service_patterns_non_id"]["train"]
    dup_te = veracity_json["duplicate_service_patterns_non_id"]["test"]
    drg = veracity_json["medical_code_and_categorical_checks"]["DiagnosisGroupCode_leading_zero_ip"]
    alpha = veracity_json["medical_code_and_categorical_checks"]["ClmDiagnosisCode_1_alphanumeric"]
    num_bene = veracity_json["numeric_anomalies"]["beneficiary_annual_amounts"]
    num_clm = veracity_json["numeric_anomalies"]["claim_amounts"]
    dt_tr = veracity_json["date_consistency"]["claim_checks"]["train"]
    dt_te = veracity_json["date_consistency"]["claim_checks"]["test"]
    tgt = veracity_json["target_distribution_and_imbalance"]
    vol_bins = tgt["train_breakdown_by_volume_bin"]
    bin_1_10 = next(b for b in vol_bins if b["volume_bin"] == "1-10")
    bin_1_10_pct_exact = round((bin_1_10["n_flag_1"] / bin_1_10["n_providers"]) * 100.0, 2)

    records = [
        ("Volume", "raw_csv_total_rows", str(veracity_json["raw_totals"]["total_rows"]), "Across 8 immutable CSV files in data/raw/"),
        ("Volume", "raw_csv_total_mib", f"{veracity_json['raw_totals']['total_mib']:.2f}", "Total raw CSV disk size (MiB)"),
        ("Duplicates", "full_row_duplicates_all_tables", "0", "Zero exact duplicate rows in all 8 CSV tables"),
        ("Duplicates", "primary_key_duplicates_all_tables", "0", "Zero PK duplicates (Provider, BeneID, ClaimID)"),
        ("Integrity", "provider_overlap_train_vs_test", str(rel["provider_overlap_train_vs_test"]), "Disjoint train/test providers (zero provider leakage)"),
        ("Integrity", "bene_overlap_train_vs_test_count", str(bene_ov["overlap_count"]), f"{bene_ov['pct_of_test_bene']:.2f}% of Test_Bene; 0 attribute diffs across 25 cols; raw BeneID excluded from ML"),
        ("Integrity", "combined_unique_bene_train_union_test", str(bene_ov["combined_unique_bene_train_union_test"]), "Unique beneficiaries across Train union Test"),
        ("Integrity", "orphan_keys_all_splits", "0", "Zero orphan Provider/BeneID and zero providers/beneficiaries without claims"),
        ("Missingness", "ClmProcedureCode_6_null_pct", "100.00%", "DROP_DOCUMENTED across all 4 claim tables"),
        ("Missingness", "ClmProcedureCode_5_null_pct_train_ip", f"{km['ClmProcedureCode_5_null_pct']['train_ip']:.2f}%", "RETAINED_FOR_PROC_COUNT (100% null in OP, ultra-sparse in IP)"),
        ("Missingness", "ClmDiagnosisCode_1_null_train_op", f"{km['ClmDiagnosisCode_1_null_op']['train_op']['null_count']} ({km['ClmDiagnosisCode_1_null_op']['train_op']['null_pct']:.2f}%)", "Tracked via missing_diag1_flag"),
        ("Missingness", "ClmAdmitDiagnosisCode_null_train_op", f"{km['ClmAdmitDiagnosisCode_null_op']['train_op']['null_count']} ({km['ClmAdmitDiagnosisCode_null_op']['train_op']['null_pct']:.2f}%)", "Expected missingness for OP claims without admission diag"),
        ("Missingness", "DeductibleAmtPaid_null_train_ip", f"{km['DeductibleAmtPaid_null_ip']['train_ip']['null_count']} ({km['DeductibleAmtPaid_null_ip']['train_ip']['null_pct']:.2f}%)", "Tracked via ip_deductible_is_missing; flag=0: 2.29%, flag=1: 2.17%"),
        ("ConstantCheck", "DeductibleAmtPaid_nonnull_ip_value", "1068.0", "Constant across all non-null IP rows (min=median=mean=max=1068.0, std=0.0, monetary units)"),
        ("CodeFidelity", "DiagnosisGroupCode_leading_zero_train_ip", str(drg["train_ip"]["leading_zero_row_count"]), f"Preserved as StringType in Silver Parquet (exact '067': {drg['train_ip']['count_exact_067']})"),
        ("CodeFidelity", "DiagnosisGroupCode_leading_zero_test_ip", str(drg["test_ip"]["leading_zero_row_count"]), f"Preserved as StringType in Silver Parquet (exact '067': {drg['test_ip']['count_exact_067']})"),
        ("CodeFidelity", "ClmDiagnosisCode_1_alpha_rows_train_op", str(alpha["train_op"]["alpha_row_count"]), "Alphanumeric ICD-style codes (e.g., V/E prefixes) preserved as StringType"),
        ("Ethics_M14", "Race_column_policy", "EXCLUDE_FROM_ML_FEATURES", "Retained in Silver for audit/provenance only; no official dictionary & discrimination risk"),
        ("NumericAnomaly", "IPAnnualReimbursementAmt_neg_count", f"train={num_bene['train_bene']['IPAnnualReimbursementAmt']['neg_count']}, test={num_bene['test_bene']['IPAnnualReimbursementAmt']['neg_count']}", "Flagged via has_neg_annual_amt (rows retained, monetary units)"),
        ("NumericAnomaly", "OPAnnualReimbursementAmt_neg_count", f"train={num_bene['train_bene']['OPAnnualReimbursementAmt']['neg_count']}, test={num_bene['test_bene']['OPAnnualReimbursementAmt']['neg_count']}", "Flagged via has_neg_annual_amt (rows retained, monetary units)"),
        ("NumericAnomaly", "InscClaimAmtReimbursed_zero_count", f"train_ip={num_clm['train_ip']['InscClaimAmtReimbursed']['zero_count']}, train_op={num_clm['train_op']['InscClaimAmtReimbursed']['zero_count']}", "Zero negative claim reimbursements; zero rows flagged via zero_reimb_flag"),
        ("DateCheck", "chronological_violations_all", "0", "ClaimEnd<Start, Discharge<Admission, DOD<DOB, Claim>DOD all 0 in Train & Test"),
        ("DateCheck", "admission_ne_claim_start_ip", f"train={dt_tr['admission_ne_claim_start_ip']}, test={dt_te['admission_ne_claim_start_ip']}", "Tracked via admit_claim_dt_mismatch"),
        ("DateCheck", "discharge_ne_claim_end_ip", f"train={dt_tr['discharge_ne_claim_end_ip']}, test={dt_te['discharge_ne_claim_end_ip']}", "Tracked via discharge_claim_dt_mismatch"),
        ("DupPattern", "is_dup_event_pattern_train", f"extra_rows={dup_tr['dup_event_extra_rows']}, flagged_rows={dup_tr['dup_event_flagged_rows']}", f"{dup_tr['dup_event_groups']} groups share (split, BeneID, Provider, Start, End, Reimb); extra_rows=SUM(cnt-1), flagged_rows=all rows with cnt>1"),
        ("DupPattern", "is_dup_event_pattern_test", f"extra_rows={dup_te['dup_event_extra_rows']}, flagged_rows={dup_te['dup_event_flagged_rows']}", f"{dup_te['dup_event_groups']} groups share (split, BeneID, Provider, Start, End, Reimb); extra_rows=SUM(cnt-1), flagged_rows=all rows with cnt>1"),
        ("TargetImbalance", "train_historic_audit_flag_1_providers", f"{tgt['train_provider_flag_dist']['1']['count']} ({tgt['train_provider_flag_dist']['1']['pct']:.2f}%)", "Mapped from PotentialFraud ('Yes'->1, 'No'->0); historical audit signal only"),
        ("TargetImbalance", "train_flag_1_reimb_share", f"{tgt['train_claim_and_reimb_share_by_flag']['1']['pct_total_reimb']:.2f}%", f"{tgt['train_claim_and_reimb_share_by_flag']['1']['pct_claims']:.2f}% of Train claims (monetary units)"),
        ("TargetImbalance", "train_volume_bin_1_to_10_flag_1_rate", f"{bin_1_10_pct_exact:.2f}%", f"Exact recalculation from counts: {bin_1_10['n_flag_1']}/{bin_1_10['n_providers']} = {bin_1_10['n_flag_1']/bin_1_10['n_providers']*100:.6f}% (rounded 2dp)"),
        ("TargetImbalance", "train_volume_bin_gt_1000_flag_1_rate", "82.50%", "66/80 high-volume providers carry historic_audit_flag=1 (motivates M14 fairness audit)"),
    ]
    return pd.DataFrame(records, columns=["category", "metric_name", "metric_value", "audit_note"])


def plot_roc_pr_curves(
    y_val: np.ndarray,
    curve_preds: dict[str, np.ndarray],
    out_path: Path,
) -> None:
    baseline_rate = float(np.mean(y_val))
    styles = {
        "PySpark_RF_Full": (COL_NAVY, "-", 2.2),
        "PySpark_LR_Full": (COL_TEAL, "-", 1.9),
        "PySpark_DT_Full": (COL_SLATE, "-.", 1.7),
        "PySpark_RF_RatioOnly": (COL_AMBER, "--", 1.9),
        "PySpark_LR_RatioOnly": (COL_GRAY, ":", 1.8),
    }

    fig, axes = plt.subplots(1, 2, figsize=(12.2, 5.2), dpi=200)
    for name, scores in curve_preds.items():
        color, ls, lw = styles[name]
        fpr, tpr, _ = roc_curve(y_val, scores)
        roc_v = roc_auc_score(y_val, scores)
        prec, rec, _ = precision_recall_curve(y_val, scores)
        pr_v = average_precision_score(y_val, scores)

        axes[0].plot(fpr, tpr, color=color, linestyle=ls, linewidth=lw, label=f"{name} (AUC={roc_v:.3f})")
        axes[1].plot(rec, prec, color=color, linestyle=ls, linewidth=lw, label=f"{name} (AP={pr_v:.3f})")

    axes[0].plot([0, 1], [0, 1], color="#CBD5E1", linestyle="--", linewidth=1.2, label="Random (0.500)")
    axes[0].set_title("ROC Curves (Validation val20)", fontsize=11, fontweight="bold", color=COL_NAVY)
    axes[0].set_xlabel("False Positive Rate")
    axes[0].set_ylabel("True Positive Rate (Recall)")
    axes[0].grid(alpha=0.25)
    axes[0].legend(loc="lower right", fontsize=8)

    axes[1].axhline(baseline_rate, color="#CBD5E1", linestyle="--", linewidth=1.2, label=f"Baseline ({baseline_rate*100:.2f}%)")
    axes[1].set_title("Precision-Recall Curves (Validation val20)", fontsize=11, fontweight="bold", color=COL_NAVY)
    axes[1].set_xlabel("Recall")
    axes[1].set_ylabel("Precision")
    axes[1].set_ylim(0.0, 1.02)
    axes[1].grid(alpha=0.25)
    axes[1].legend(loc="upper right", fontsize=8)

    fig.suptitle("ClaimLens — PySpark MLlib Validation Curves (Historic Audit Signal)", fontsize=12.5, fontweight="bold", y=1.01)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def plot_confusion_matrices(
    best_name: str,
    cm_050: dict[str, Any],
    cm_top: dict[str, Any],
    out_path: Path,
) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(10.4, 4.6), dpi=200)
    specs = [
        (axes[0], cm_050, f"Threshold = 0.50\n(F1={cm_050['f1']:.3f}, P={cm_050['precision']:.3f}, R={cm_050['recall']:.3f})"),
        (axes[1], cm_top, f"Operational Threshold = {cm_top['threshold']:.2f}\n(F1={cm_top['f1']:.3f}, P={cm_top['precision']:.3f}, R={cm_top['recall']:.3f})"),
    ]
    for ax, cm, title in specs:
        mat = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]])
        im = ax.imshow(mat, cmap="Blues", vmin=0)
        for (r, c), val in np.ndenumerate(mat):
            txt_color = "white" if val > mat.max() * 0.55 else COL_NAVY
            label = ["TN", "FP", "FN", "TP"][r * 2 + c]
            ax.text(c, r, f"{label}\n{val:,}", ha="center", va="center", color=txt_color, fontsize=12, fontweight="bold")
        ax.set_xticks([0, 1])
        ax.set_yticks([0, 1])
        ax.set_xticklabels(["Pred Low (0)", "Pred High (1)"])
        ax.set_yticklabels(["Actual 0", "Actual 1"])
        ax.set_title(title, fontsize=10.5, fontweight="bold", color=COL_NAVY)
        fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)

    fig.suptitle(f"ClaimLens — Confusion Matrix: {best_name} (val20, n={cm_050['tn']+cm_050['fp']+cm_050['fn']+cm_050['tp']:,})", fontsize=12, fontweight="bold", y=1.02)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def plot_feature_importance_rf(df_fi: pd.DataFrame, out_path: Path) -> None:
    sub = df_fi[(df_fi["model_name"] == "PySpark_RF_Full") & (df_fi["metric_type"] == "gini_importance")].copy()
    sub = sub.sort_values("value", ascending=False).head(15).iloc[::-1]

    colors = [COL_AMBER if grp == "VOLUME_SCALE" else COL_TEAL for grp in sub["feature_group"]]
    fig, ax = plt.subplots(figsize=(10.2, 6.2), dpi=200)
    bars = ax.barh(sub["feature_name"], sub["value"], color=colors, edgecolor="none")
    for b in bars:
        w = b.get_width()
        ax.text(w + 0.002, b.get_y() + b.get_height() / 2, f"{w:.3f}", va="center", fontsize=8, color=COL_NAVY)

    from matplotlib.patches import Patch
    legend_handles = [
        Patch(facecolor=COL_TEAL, label="Group A: Ratio / Rate / Profile (25)"),
        Patch(facecolor=COL_AMBER, label="Group B: Volume / Scale (7)"),
    ]
    ax.legend(handles=legend_handles, loc="lower right", fontsize=9)
    ax.set_xlabel("RandomForest Feature Importance (Normalized)")
    ax.set_title("ClaimLens — Top 15 Feature Importances (PySpark_RF_Full)", fontsize=12, fontweight="bold", color=COL_NAVY)
    ax.set_xlim(0, sub["value"].max() * 1.16)
    ax.grid(axis="x", alpha=0.25)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def plot_fairness_by_volume_bin(
    df_fair: pd.DataFrame,
    full_label: str,
    ratio_label: str,
    out_path: Path,
) -> None:
    sub_full = df_fair[(df_fair["model_variant"] == full_label) & (df_fair["threshold_mode"] == "operational_f1") & (df_fair["group_type"] == "volume_bin")].set_index("group_value")
    sub_ratio = df_fair[(df_fair["model_variant"] == ratio_label) & (df_fair["threshold_mode"] == "operational_f1") & (df_fair["group_type"] == "volume_bin")].set_index("group_value")
    bins = [b for b in VOLUME_BIN_ORDER if b in sub_full.index and b in sub_ratio.index]

    x = np.arange(len(bins))
    w = 0.36
    fig, axes = plt.subplots(1, 2, figsize=(12.2, 5.0), dpi=200)

    for ax, metric, title in (
        (axes[0], "fpr", "False Positive Rate (FPR) by Volume Bin"),
        (axes[1], "predicted_flag_rate", "Predicted Flag Rate by Volume Bin"),
    ):
        v_full = [0.0 if pd.isna(sub_full.loc[b, metric]) else float(sub_full.loc[b, metric]) * 100.0 for b in bins]
        v_ratio = [0.0 if pd.isna(sub_ratio.loc[b, metric]) else float(sub_ratio.loc[b, metric]) * 100.0 for b in bins]

        b1 = ax.bar(x - w / 2, v_full, width=w, color=COL_NAVY, label=f"{full_label} (Full)")
        b2 = ax.bar(x + w / 2, v_ratio, width=w, color=COL_AMBER, label=f"{ratio_label} (Ratio-Only)")
        for bar in list(b1) + list(b2):
            h = bar.get_height()
            ax.text(bar.get_x() + bar.get_width() / 2, h + 1.2, f"{h:.1f}%", ha="center", va="bottom", fontsize=7.5)

        ax.set_xticks(x)
        ax.set_xticklabels(bins)
        ax.set_xlabel("Provider Volume Bin (claims)")
        ax.set_ylabel("Rate (%)")
        ax.set_ylim(0, max(max(v_full + v_ratio, default=10.0) * 1.18, 15.0))
        ax.set_title(title, fontsize=10.8, fontweight="bold", color=COL_NAVY)
        ax.grid(axis="y", alpha=0.25)
        ax.legend(fontsize=8.5)

    fig.suptitle("ClaimLens — M14 Fairness Audit: Full vs Ratio-Only on val20 (operational_f1)", fontsize=12, fontweight="bold", y=1.02)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def plot_threshold_tradeoff(curve_df: pd.DataFrame, t_op: float, best_name: str, out_path: Path) -> None:
    fig, ax = plt.subplots(figsize=(9.8, 5.2), dpi=200)
    t = curve_df["threshold"]
    ax.plot(t, curve_df["precision"], marker="o", markersize=4, color=COL_NAVY, linewidth=2.0, label="Precision")
    ax.plot(t, curve_df["recall"], marker="s", markersize=4, color=COL_TEAL, linewidth=2.0, label="Recall")
    ax.plot(t, curve_df["f1"], marker="^", markersize=4.5, color=COL_AMBER, linewidth=2.2, label="F1 Score")
    ax.plot(t, curve_df["pct_flagged"] / 100.0, linestyle="--", marker="d", markersize=3.5, color=COL_SLATE, linewidth=1.8, label="Share of Providers Flagged")
    ax.axvline(t_op, color=COL_AMBER, linestyle=":", linewidth=1.8, label=f"Selected t_op = {t_op:.2f}")

    ax.set_xlabel("Decision Threshold (audit_priority_score)")
    ax.set_ylabel("Metric Value / Proportion (0–1)")
    ax.set_xlim(0.08, 0.92)
    ax.set_ylim(0.0, 1.03)
    ax.set_title(f"ClaimLens — Threshold Trade-off ({best_name}, val20)", fontsize=12, fontweight="bold", color=COL_NAVY)
    ax.grid(alpha=0.25)
    ax.legend(loc="best", fontsize=8.5)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def plot_volume_comparison(
    raw_mib: float,
    silver_mib: float,
    gold_mib: float,
    ratio_raw_silver: float,
    saved_pct: float,
    out_path: Path,
) -> None:
    labels = ["Raw CSV\n(8 files)", "Silver Parquet\n(Snappy, 3 datasets)", "Gold Power BI CSV\n(11 aggregate/model files)"]
    vals = [raw_mib, silver_mib, gold_mib]
    colors = [COL_SLATE, COL_TEAL, COL_NAVY]

    fig, ax = plt.subplots(figsize=(9.2, 4.8), dpi=200)
    bars = ax.bar(labels, vals, color=colors, width=0.52)
    for bar, v in zip(bars, vals):
        ax.text(bar.get_x() + bar.get_width() / 2, v + max(vals) * 0.02, f"{v:.2f} MiB", ha="center", va="bottom", fontsize=10, fontweight="bold", color=COL_NAVY)

    ax.annotate(
        f"Raw → Silver: {ratio_raw_silver:.2f}× smaller\n({saved_pct:.2f}% disk saved)",
        xy=(1, silver_mib + max(vals) * 0.08),
        xytext=(1.0, raw_mib * 0.72),
        ha="center",
        fontsize=9.5,
        fontweight="bold",
        color=COL_TEAL,
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#F0FDFA", edgecolor=COL_TEAL, linewidth=1.0),
        arrowprops=dict(arrowstyle="->", color=COL_TEAL, lw=1.3),
    )

    ax.set_ylabel("Disk Footprint (MiB)")
    ax.set_ylim(0, max(vals) * 1.18)
    ax.set_title("ClaimLens — Storage Volume Comparison (Raw CSV vs Silver Parquet vs Gold CSV)", fontsize=11.5, fontweight="bold", color=COL_NAVY)
    ax.grid(axis="y", alpha=0.25)
    fig.tight_layout()
    fig.savefig(out_path, dpi=200, bbox_inches="tight")
    plt.close(fig)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ClaimLens Stage 3: Features, MLlib, Benchmark, Fairness & Gold Layer")
    parser.add_argument(
        "--keep-ui-alive",
        action="store_true",
        help="Keep SparkSession alive after completion so Spark Web UI can be inspected manually.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    t_total_start = time.perf_counter()
    spark: SparkSession | None = None
    failures: list[str] = []

    GOLD_DIR.mkdir(parents=True, exist_ok=True)
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    try:
        # Load Stage 2 metrics for Gold summary & pipeline telemetry.
        veracity_json = json.loads((METRICS_DIR / "veracity_summary.json").read_text(encoding="utf-8"))
        stage2_rt = json.loads((METRICS_DIR / "stage2_ingest_runtime.json").read_text(encoding="utf-8"))

        spark = build_spark("ClaimLens-Stage3-MLlib-Gold", driver_memory="6g", shuffle_partitions="8")
        ui_url = spark.sparkContext.uiWebUrl
        print(f"Project root   : {PROJECT_ROOT}")
        print(f"Spark version  : {spark.version}")
        print(f"Spark Web UI   : {ui_url}")
        print(f"Python version : {sys.version.split()[0]} | scikit-learn: {sklearn.__version__} | matplotlib: {matplotlib.__version__}")

        # ------------------------------------------------------------------
        # 1. FEATURE ENGINEERING (693,603 claims -> 6,763 providers)
        # ------------------------------------------------------------------
        print("\n=== [1] Aggregating Provider-Level Features (693,603 claims -> 6,763 providers) ===")
        df_prov, feature_agg_sec = build_provider_features(spark)
        print(f"  Feature aggregation complete: 6,763 rows, {len(ALL_FEATURES)} ML features (25 ratio + 7 volume) in {feature_agg_sec:.3f}s")

        # ------------------------------------------------------------------
        # 2. DETERMINISTIC STRATIFIED 80/20 SPLIT & CLASS WEIGHTING
        # ------------------------------------------------------------------
        print("\n=== [2] Deterministic Stratified 80/20 Split & Class Weighting ===")
        train_full_df = df_prov.filter(F.col("dataset_split") == "train").cache()
        test_df = df_prov.filter(F.col("dataset_split") == "test").cache()

        split_win = Window.partitionBy(TARGET_COL).orderBy(
            F.sha2(F.concat_ws("|", F.lit(str(RANDOM_SEED)), F.col("Provider")), 256),
            F.col("Provider").asc(),
        )
        train_split_df = (
            train_full_df
            .withColumn("_rn", F.row_number().over(split_win))
            .withColumn("_split80", F.when((F.col("_rn") - 1) % 5 == 0, F.lit("val20")).otherwise(F.lit("train80")))
            .drop("_rn")
            .cache()
        )

        weights_80, counts_80 = compute_class_weights(train_split_df.filter(F.col("_split80") == "train80"))
        train80_df = attach_class_weight(train_split_df.filter(F.col("_split80") == "train80"), weights_80).cache()
        val20_df = train_split_df.filter(F.col("_split80") == "val20").cache()

        n_train80 = train80_df.count()
        n_val20 = val20_df.count()
        val_counts_rows = val20_df.groupBy(TARGET_COL).count().collect()
        counts_val = {int(r[TARGET_COL]): int(r["count"]) for r in val_counts_rows}

        print(f"  train80 : {n_train80:,} rows | class 0={counts_80[0]:,}, class 1={counts_80[1]:,} ({counts_80[1]/n_train80*100:.2f}%)")
        print(f"  val20   : {n_val20:,} rows | class 0={counts_val[0]:,}, class 1={counts_val[1]:,} ({counts_val[1]/n_val20*100:.2f}%)")
        print(f"  weights : {weights_80}")

        # Collect ordered Pandas copies of train80, val20, and all providers for evaluation & sklearn benchmark.
        val20_pd = val20_df.orderBy("Provider").toPandas()
        train80_pd = train80_df.orderBy("Provider").toPandas()
        all_prov_pd = df_prov.orderBy("Provider").toPandas()
        y_val = val20_pd[TARGET_COL].to_numpy().astype(int)
        val_reimb = val20_pd["total_reimb"].to_numpy(dtype=float)

        # ------------------------------------------------------------------
        # 3. PYSPARK MLLIB EXPERIMENTS (5 MODELS)
        # ------------------------------------------------------------------
        print("\n=== [3] Training & Evaluating 5 PySpark MLlib Pipelines (M11) ===")
        experiment_specs = [
            ("PySpark_LR_Full", ALL_FEATURES, "lr", "Full"),
            ("PySpark_DT_Full", ALL_FEATURES, "dt", "Full"),
            ("PySpark_RF_Full", ALL_FEATURES, "rf", "Full"),
            ("PySpark_LR_RatioOnly", RATIO_RATE_FEATURES, "lr", "RatioOnly"),
            ("PySpark_RF_RatioOnly", RATIO_RATE_FEATURES, "rf", "RatioOnly"),
        ]

        roc_eval = BinaryClassificationEvaluator(labelCol=TARGET_COL, rawPredictionCol="rawPrediction", metricName="areaUnderROC")
        pr_eval = BinaryClassificationEvaluator(labelCol=TARGET_COL, rawPredictionCol="rawPrediction", metricName="areaUnderPR")

        model_rows: list[dict[str, Any]] = []
        fitted_80_models: dict[str, PipelineModel] = {}
        val_scores_map: dict[str, np.ndarray] = {}
        spark_eval_crosscheck: dict[str, dict[str, float]] = {}

        for name, feat_cols, kind, feat_set_label in experiment_specs:
            pipe = build_pyspark_pipeline(feat_cols, kind)
            t_tr = time.perf_counter()
            model = pipe.fit(train80_df)
            train_sec = round(time.perf_counter() - t_tr, 4)

            # Spark BinaryClassificationEvaluator cross-check (on rawPrediction).
            pred_spark = model.transform(val20_df)
            sp_roc = round(float(roc_eval.evaluate(pred_spark)), 4)
            sp_pr = round(float(pr_eval.evaluate(pred_spark)), 4)
            spark_eval_crosscheck[name] = {"spark_areaUnderROC": sp_roc, "spark_areaUnderPR": sp_pr}

            scored_pd, pred_sec = score_pyspark_to_arrays(model, val20_df)
            assert (scored_pd["Provider"].to_numpy() == val20_pd["Provider"].to_numpy()).all()
            scores = scored_pd["score"].to_numpy(dtype=float)

            metrics = evaluate_predictions(y_val, scores, threshold=0.50)
            row = {
                "model_name": name,
                "framework": "PySpark MLlib",
                "feature_set": feat_set_label,
                "n_features": len(feat_cols),
                "threshold": 0.50,
                "accuracy": metrics["accuracy"],
                "precision": metrics["precision"],
                "recall": metrics["recall"],
                "f1": metrics["f1"],
                "roc_auc": metrics["roc_auc"],
                "pr_auc": metrics["pr_auc"],
                "tp": metrics["tp"],
                "fp": metrics["fp"],
                "tn": metrics["tn"],
                "fn": metrics["fn"],
                "train_time_sec": train_sec,
                "predict_time_sec": pred_sec,
                "train_rows_per_sec": round(n_train80 / train_sec, 2) if train_sec > 0 else None,
            }
            model_rows.append(row)
            fitted_80_models[name] = model
            val_scores_map[name] = scores
            print(
                f"  {name:<22} | PR-AUC={metrics['pr_auc']:.4f} | ROC-AUC={metrics['roc_auc']:.4f} | "
                f"F1={metrics['f1']:.4f} | P={metrics['precision']:.4f} | R={metrics['recall']:.4f} | "
                f"train={train_sec:.2f}s | pred={pred_sec:.2f}s"
            )

        # Select best Full-Features PySpark model (PR-AUC primary, ROC-AUC tie-break).
        full_candidates = [r for r in model_rows if r["framework"] == "PySpark MLlib" and r["feature_set"] == "Full"]
        best_full_row = max(full_candidates, key=lambda r: (r["pr_auc"], r["roc_auc"]))
        best_full_name = best_full_row["model_name"]

        # Pair with matching algorithm RatioOnly model (fallback to best PR-AUC RatioOnly).
        paired_ratio_candidate = best_full_name.replace("_Full", "_RatioOnly")
        ratio_candidates = [r for r in model_rows if r["framework"] == "PySpark MLlib" and r["feature_set"] == "RatioOnly"]
        if any(r["model_name"] == paired_ratio_candidate for r in ratio_candidates):
            paired_ratio_name = paired_ratio_candidate
        else:
            paired_ratio_name = max(ratio_candidates, key=lambda r: (r["pr_auc"], r["roc_auc"]))["model_name"]

        print(f"  -> Best Full Model     : {best_full_name} (PR-AUC={best_full_row['pr_auc']:.4f}, ROC-AUC={best_full_row['roc_auc']:.4f})")
        print(f"  -> Paired Ratio-Only   : {paired_ratio_name}")

        # ------------------------------------------------------------------
        # 4. THRESHOLD TUNING & OPERATIONAL TIERS (val20)
        # ------------------------------------------------------------------
        print("\n=== [4] Threshold Tuning & Operational Tiers (val20) ===")
        best_val_scores = val_scores_map[best_full_name]
        ratio_val_scores = val_scores_map[paired_ratio_name]

        curve_rows, t_op = compute_threshold_sweep(y_val, best_val_scores, val_reimb)
        curve_df = pd.DataFrame(curve_rows)
        ratio_curve_rows, t_op_ratio = compute_threshold_sweep(y_val, ratio_val_scores, val_reimb)

        t_med = round(max(0.25, t_op * 0.5), 4)
        if not (0.0 < t_med < t_op):
            t_med = round(t_op * 0.5, 4)
        assert 0.0 < t_med < t_op, f"Invalid tier thresholds: t_med={t_med}, t_op={t_op}"

        cm_full_050 = evaluate_predictions(y_val, best_val_scores, threshold=0.50)
        cm_full_top = evaluate_predictions(y_val, best_val_scores, threshold=t_op)
        cm_ratio_050 = evaluate_predictions(y_val, ratio_val_scores, threshold=0.50)
        cm_ratio_top = evaluate_predictions(y_val, ratio_val_scores, threshold=t_op_ratio)

        # Share of val20 reimbursement on flagged providers
        pct_reimb_full_050 = round(float(np.sum(val_reimb[best_val_scores >= 0.50]) / np.sum(val_reimb) * 100.0), 4)
        pct_reimb_full_top = round(float(np.sum(val_reimb[best_val_scores >= t_op]) / np.sum(val_reimb) * 100.0), 4)
        print(f"  t_op ({best_full_name}) = {t_op:.2f} (F1={cm_full_top['f1']:.4f}, P={cm_full_top['precision']:.4f}, R={cm_full_top['recall']:.4f}, reimb_flagged={pct_reimb_full_top:.2f}%)")
        print(f"  t_med = {t_med:.4f} | t_op_ratio ({paired_ratio_name}) = {t_op_ratio:.2f}")

        # ------------------------------------------------------------------
        # 5. SCIKIT-LEARN 1.9.1 BENCHMARK ON IDENTICAL train80 / val20
        # ------------------------------------------------------------------
        print("\n=== [5] Running scikit-learn Benchmark on Identical Split ===")
        X_tr = train80_pd[ALL_FEATURES].to_numpy(dtype=float)
        y_tr = train80_pd[TARGET_COL].to_numpy().astype(int)
        X_va = val20_pd[ALL_FEATURES].to_numpy(dtype=float)

        sk_specs = [
            (
                "Sklearn_LR_Full",
                SkPipeline([
                    ("imputer", SimpleImputer(strategy="median")),
                    ("scaler", SkStandardScaler()),
                    ("clf", SkLogisticRegression(C=1.0, max_iter=1000, class_weight="balanced", random_state=RANDOM_SEED)),
                ]),
            ),
            (
                "Sklearn_RF_Full",
                SkPipeline([
                    ("imputer", SimpleImputer(strategy="median")),
                    ("clf", SkRandomForestClassifier(n_estimators=120, max_depth=8, class_weight="balanced", random_state=RANDOM_SEED, n_jobs=1)),
                ]),
            ),
        ]

        for name, sk_pipe in sk_specs:
            t_tr = time.perf_counter()
            sk_pipe.fit(X_tr, y_tr)
            train_sec = round(time.perf_counter() - t_tr, 4)

            t_pr = time.perf_counter()
            scores = sk_pipe.predict_proba(X_va)[:, 1]
            pred_sec = round(time.perf_counter() - t_pr, 4)

            metrics = evaluate_predictions(y_val, scores, threshold=0.50)
            model_rows.append(
                {
                    "model_name": name,
                    "framework": "scikit-learn",
                    "feature_set": "Full",
                    "n_features": len(ALL_FEATURES),
                    "threshold": 0.50,
                    "accuracy": metrics["accuracy"],
                    "precision": metrics["precision"],
                    "recall": metrics["recall"],
                    "f1": metrics["f1"],
                    "roc_auc": metrics["roc_auc"],
                    "pr_auc": metrics["pr_auc"],
                    "tp": metrics["tp"],
                    "fp": metrics["fp"],
                    "tn": metrics["tn"],
                    "fn": metrics["fn"],
                    "train_time_sec": train_sec,
                    "predict_time_sec": pred_sec,
                    "train_rows_per_sec": round(n_train80 / train_sec, 2) if train_sec > 0 else None,
                }
            )
            print(
                f"  {name:<22} | PR-AUC={metrics['pr_auc']:.4f} | ROC-AUC={metrics['roc_auc']:.4f} | "
                f"F1={metrics['f1']:.4f} | train={train_sec:.4f}s | pred={pred_sec:.4f}s"
            )

        # ------------------------------------------------------------------
        # 6. M14 BIAS & FAIRNESS AUDIT (val20, Full vs Ratio-Only)
        # ------------------------------------------------------------------
        print("\n=== [6] Running M14 Fairness & Volume-Bias Audit (val20) ===")
        val_eval_pd = val20_pd[["Provider", TARGET_COL, "volume_bin", "service_type"]].copy()
        val_eval_pd["score_full"] = best_val_scores
        val_eval_pd["score_ratio"] = ratio_val_scores

        fairness_rows = (
            compute_fairness_rows(val_eval_pd, "score_full", t_op, best_full_name, "operational_f1")
            + compute_fairness_rows(val_eval_pd, "score_ratio", t_op_ratio, paired_ratio_name, "operational_f1")
            + compute_fairness_rows(val_eval_pd, "score_full", 0.50, best_full_name, "fixed_0.50")
            + compute_fairness_rows(val_eval_pd, "score_ratio", 0.50, paired_ratio_name, "fixed_0.50")
        )
        fairness_df = pd.DataFrame(fairness_rows)

        # ------------------------------------------------------------------
        # 7. STAGE 5 DEPLOYMENT: REFIT 100% TRAIN & BATCH SCORE TEST
        # ------------------------------------------------------------------
        print("\n=== [7] Refitting Best Full & Ratio-Only Models on 100% Train (5,410) & Batch Scoring Test (1,353) ===")
        weights_full_train, counts_full_train = compute_class_weights(train_full_df)
        train_full_w = attach_class_weight(train_full_df, weights_full_train).cache()

        best_kind = best_full_name.split("_")[1].lower()  # lr / dt / rf
        ratio_kind = paired_ratio_name.split("_")[1].lower()

        t_refit = time.perf_counter()
        best_full_refit = build_pyspark_pipeline(ALL_FEATURES, best_kind).fit(train_full_w)
        ratio_refit = build_pyspark_pipeline(RATIO_RATE_FEATURES, ratio_kind).fit(train_full_w)
        refit_sec = round(time.perf_counter() - t_refit, 3)

        best_model_dir = MODELS_DIR / "claimlens_best_model"
        best_full_refit.write().overwrite().save(str(best_model_dir.resolve()))
        print(f"  Saved best model to    : {best_model_dir} (refit={refit_sec:.3f}s)")

        # Score Test (unlabeled batch), Train80 (refit reference), keep Val20 (holdout!)
        test_full_sc, test_pred_sec = score_pyspark_to_arrays(best_full_refit, test_df)
        test_ratio_sc, _ = score_pyspark_to_arrays(ratio_refit, test_df)

        train80_full_sc, _ = score_pyspark_to_arrays(best_full_refit, train80_df)
        train80_ratio_sc, _ = score_pyspark_to_arrays(ratio_refit, train80_df)

        val20_scores_df = pd.DataFrame(
            {
                "Provider": val20_pd["Provider"].to_numpy(),
                "score_origin": "train_val_holdout",
                "audit_priority_score": best_val_scores,
                "ratio_only_score": ratio_val_scores,
            }
        )
        train80_scores_df = pd.DataFrame(
            {
                "Provider": train80_full_sc["Provider"].to_numpy(),
                "score_origin": "train_fit_reference",
                "audit_priority_score": train80_full_sc["score"].to_numpy(dtype=float),
                "ratio_only_score": train80_ratio_sc["score"].to_numpy(dtype=float),
            }
        )
        test_scores_df = pd.DataFrame(
            {
                "Provider": test_full_sc["Provider"].to_numpy(),
                "score_origin": "test_batch_unlabeled",
                "audit_priority_score": test_full_sc["score"].to_numpy(dtype=float),
                "ratio_only_score": test_ratio_sc["score"].to_numpy(dtype=float),
            }
        )

        combined_scores = pd.concat([train80_scores_df, val20_scores_df, test_scores_df], ignore_index=True)
        prov_scores_df = all_prov_pd.merge(combined_scores, on="Provider", how="inner")

        assert len(prov_scores_df) == 6_763, f"Expected 6,763 merged scores, got {len(prov_scores_df)}"
        assert prov_scores_df["Provider"].nunique() == 6_763
        assert (prov_scores_df["audit_priority_score"] >= 0.0).all() and (prov_scores_df["audit_priority_score"] <= 1.0).all()
        assert (prov_scores_df["ratio_only_score"] >= 0.0).all() and (prov_scores_df["ratio_only_score"] <= 1.0).all()

        prov_scores_df["audit_priority_flag"] = (prov_scores_df["audit_priority_score"] >= t_op).astype(int)
        prov_scores_df["ratio_only_flag"] = (prov_scores_df["ratio_only_score"] >= t_op_ratio).astype(int)
        prov_scores_df["audit_priority_tier"] = prov_scores_df["audit_priority_score"].apply(
            lambda s: assign_tier(float(s), t_op, t_med)
        )
        prov_scores_df["score_delta_full_minus_ratio"] = (
            prov_scores_df["audit_priority_score"] - prov_scores_df["ratio_only_score"]
        ).round(6)
        prov_scores_df["audit_priority_score"] = prov_scores_df["audit_priority_score"].round(6)
        prov_scores_df["ratio_only_score"] = prov_scores_df["ratio_only_score"].round(6)

        train80_neg_pd = train80_pd[train80_pd[TARGET_COL] == 0]
        prov_scores_df["top_risk_reason"] = build_top_risk_reasons(
            prov_scores_df, train80_neg_pd, prov_scores_df["audit_priority_tier"]
        )

        # Ensure NULL/NaN historic_audit_flag on all test rows.
        prov_scores_df[TARGET_COL] = pd.Series(prov_scores_df[TARGET_COL], dtype="Int64")
        assert prov_scores_df.loc[prov_scores_df["score_origin"] == "test_batch_unlabeled", TARGET_COL].isna().all()

        test_tier_dist = (
            prov_scores_df.loc[prov_scores_df["score_origin"] == "test_batch_unlabeled", "audit_priority_tier"]
            .value_counts()
            .reindex(["High", "Medium", "Low"], fill_value=0)
            .to_dict()
        )
        print(f"  Test (1,353) tier dist : {test_tier_dist}")

        # ------------------------------------------------------------------
        # 8. EXPORT 11 GOLD LAYER CSVs FOR POWER BI DESKTOP
        # ------------------------------------------------------------------
        print("\n=== [8] Exporting 11 Gold Layer CSVs to data/gold_powerbi/ ===")
        # 1. dim_provider.csv
        dim_cols = [
            "Provider",
            "dataset_split",
            "service_type",
            "volume_bin",
            "primary_state_code",
            *RATIO_RATE_FEATURES,
            *VOLUME_SCALE_FEATURES,
            "ip_reimb_total",
            "op_reimb_total",
            "total_deductible",
        ]
        dim_provider_df = all_prov_pd[dim_cols].copy()
        dim_provider_df.to_csv(GOLD_DIR / "dim_provider.csv", index=False, encoding="utf-8")

        # 2. fact_provider_scores.csv
        score_cols = [
            "Provider",
            "dataset_split",
            "score_origin",
            "audit_priority_score",
            "audit_priority_flag",
            "audit_priority_tier",
            "ratio_only_score",
            "ratio_only_flag",
            TARGET_COL,
            "score_delta_full_minus_ratio",
            "top_risk_reason",
        ]
        fact_provider_scores_df = prov_scores_df[score_cols].copy()
        fact_provider_scores_df.to_csv(GOLD_DIR / "fact_provider_scores.csv", index=False, encoding="utf-8")

        # 3. fact_state_service_summary.csv & 4. fact_monthly_trends.csv (computed via Spark SQL/DF from Silver)
        claims_silver = spark.read.parquet(str(SILVER_DIR / "claims_enriched.parquet"))
        prov_state_df = df_prov.select("Provider", "primary_state_code")
        state_summary_pd = (
            claims_silver.join(prov_state_df, on="Provider", how="left")
            .groupBy("dataset_split", "primary_state_code", "claim_type")
            .agg(
                F.count("*").alias("n_claims"),
                F.round(F.sum("InscClaimAmtReimbursed"), 2).alias("total_reimb"),
                F.countDistinct("BeneID").alias("n_unique_bene"),
                F.countDistinct("Provider").alias("n_providers"),
            )
            .orderBy("dataset_split", "primary_state_code", "claim_type")
            .toPandas()
        )
        state_summary_pd.to_csv(GOLD_DIR / "fact_state_service_summary.csv", index=False, encoding="utf-8")

        monthly_trends_pd = (
            claims_silver.groupBy("claim_year_month", "dataset_split", "claim_type")
            .agg(
                F.count("*").alias("n_claims"),
                F.round(F.sum("InscClaimAmtReimbursed"), 2).alias("total_reimb"),
                F.countDistinct("BeneID").alias("n_unique_bene"),
            )
            .orderBy("claim_year_month", "dataset_split", "claim_type")
            .toPandas()
        )
        monthly_trends_pd["claim_year_month"] = pd.to_datetime(monthly_trends_pd["claim_year_month"]).dt.strftime("%Y-%m-%d")
        monthly_trends_pd.to_csv(GOLD_DIR / "fact_monthly_trends.csv", index=False, encoding="utf-8")

        # 5. fact_model_comparison.csv
        model_comp_df = pd.DataFrame(model_rows)
        model_comp_df.to_csv(GOLD_DIR / "fact_model_comparison.csv", index=False, encoding="utf-8")

        # 6. fact_threshold_curve.csv
        curve_df.to_csv(GOLD_DIR / "fact_threshold_curve.csv", index=False, encoding="utf-8")

        # 7. fact_confusion_matrix.csv
        cm_rows = [
            {"model_name": best_full_name, "threshold_label": "fixed_0.50", "threshold_value": 0.50, **{k: cm_full_050[k] for k in ("tp", "fp", "tn", "fn", "accuracy", "precision", "recall", "f1")}},
            {"model_name": best_full_name, "threshold_label": "operational_f1", "threshold_value": t_op, **{k: cm_full_top[k] for k in ("tp", "fp", "tn", "fn", "accuracy", "precision", "recall", "f1")}},
            {"model_name": paired_ratio_name, "threshold_label": "fixed_0.50", "threshold_value": 0.50, **{k: cm_ratio_050[k] for k in ("tp", "fp", "tn", "fn", "accuracy", "precision", "recall", "f1")}},
            {"model_name": paired_ratio_name, "threshold_label": "operational_f1", "threshold_value": t_op_ratio, **{k: cm_ratio_top[k] for k in ("tp", "fp", "tn", "fn", "accuracy", "precision", "recall", "f1")}},
        ]
        pd.DataFrame(cm_rows).to_csv(GOLD_DIR / "fact_confusion_matrix.csv", index=False, encoding="utf-8")

        # 8. fact_feature_importance.csv (RF Full, RF RatioOnly, LR Full standardized coeffs)
        fi_rows: list[dict[str, Any]] = []
        rf_full_stage = fitted_80_models["PySpark_RF_Full"].stages[-1]
        for fname, val in zip(ALL_FEATURES, rf_full_stage.featureImportances.toArray()):
            fi_rows.append(
                {
                    "model_name": "PySpark_RF_Full",
                    "feature_set": "Full",
                    "metric_type": "gini_importance",
                    "feature_name": fname,
                    "feature_group": "RATIO_RATE" if fname in RATIO_RATE_FEATURES else "VOLUME_SCALE",
                    "value": round(float(val), 6),
                    "abs_value": round(abs(float(val)), 6),
                }
            )
        rf_ratio_stage = fitted_80_models["PySpark_RF_RatioOnly"].stages[-1]
        for fname, val in zip(RATIO_RATE_FEATURES, rf_ratio_stage.featureImportances.toArray()):
            fi_rows.append(
                {
                    "model_name": "PySpark_RF_RatioOnly",
                    "feature_set": "RatioOnly",
                    "metric_type": "gini_importance",
                    "feature_name": fname,
                    "feature_group": "RATIO_RATE",
                    "value": round(float(val), 6),
                    "abs_value": round(abs(float(val)), 6),
                }
            )
        lr_full_stage = fitted_80_models["PySpark_LR_Full"].stages[-1]
        for fname, val in zip(ALL_FEATURES, lr_full_stage.coefficients.toArray()):
            fi_rows.append(
                {
                    "model_name": "PySpark_LR_Full",
                    "feature_set": "Full",
                    "metric_type": "standardized_coef",
                    "feature_name": fname,
                    "feature_group": "RATIO_RATE" if fname in RATIO_RATE_FEATURES else "VOLUME_SCALE",
                    "value": round(float(val), 6),
                    "abs_value": round(abs(float(val)), 6),
                }
            )
        fi_df = pd.DataFrame(fi_rows).sort_values(["model_name", "abs_value"], ascending=[True, False])
        fi_df.to_csv(GOLD_DIR / "fact_feature_importance.csv", index=False, encoding="utf-8")

        # 9. fact_fairness_audit.csv
        fairness_df.to_csv(GOLD_DIR / "fact_fairness_audit.csv", index=False, encoding="utf-8")

        # 10. fact_veracity_summary.csv
        veracity_gold_df = build_veracity_gold_table(veracity_json)
        veracity_gold_df.to_csv(GOLD_DIR / "fact_veracity_summary.csv", index=False, encoding="utf-8")

        # 11. fact_pipeline_metrics.csv (compute preliminary Gold size after first 10 CSVs, then re-measure after writing).
        raw_bytes = dir_size_bytes(RAW_DIR)
        silver_bytes = dir_size_bytes(SILVER_DIR)
        s2_t = stage2_rt["timings_sec"]
        s2_sum_phases = round(
            s2_t["ingest_raw"] + s2_t["veracity_audit"] + s2_t["transform_and_write_silver"] + s2_t["verify_readback"],
            3,
        )
        s2_overhead = round(s2_t["total_stage2_runtime_sec"] - s2_sum_phases, 3)

        stage3_elapsed_so_far = round(time.perf_counter() - t_total_start, 3)

        def build_pipeline_metrics_df(gold_total_bytes: int, total_s3_sec: float) -> pd.DataFrame:
            raw_mib = bytes_to_mib(raw_bytes)
            silver_mib = bytes_to_mib(silver_bytes)
            gold_mib = bytes_to_mib(gold_total_bytes)
            rows_pm = [
                ("Storage", "raw_csv_8_files", "MiB", round(raw_mib, 4), f"{raw_bytes:,} bytes across 8 immutable CSVs"),
                ("Storage", "silver_parquet_snappy", "MiB", round(silver_mib, 4), f"{silver_bytes:,} bytes across 3 Parquet datasets"),
                ("Storage", "gold_powerbi_csv_11_files", "MiB", round(gold_mib, 4), f"{gold_total_bytes:,} bytes across 11 Gold Layer CSVs"),
                ("Storage", "raw_to_silver_compression_ratio", "x", stage2_rt["storage_comparison"]["raw_to_silver_ratio"], f"{stage2_rt['storage_comparison']['space_saved_pct']:.2f}% disk saved"),
                ("Runtime_Stage2", "ingest_raw", "sec", s2_t["ingest_raw"], "Strict CSV ingest (inferSchema=False, FAILFAST)"),
                ("Runtime_Stage2", "veracity_audit", "sec", s2_t["veracity_audit"], "Full 8-table PySpark veracity audit"),
                ("Runtime_Stage2", "transform_and_write_silver", "sec", s2_t["transform_and_write_silver"], "Join, derive flags, write Snappy Parquet"),
                ("Runtime_Stage2", "verify_readback", "sec", s2_t["verify_readback"], "Disk read-back & leading-zero checks"),
                ("Runtime_Stage2", "overhead_startup_cleanup", "sec", s2_overhead, f"Spark startup/JVM init & teardown delta ({s2_t['total_stage2_runtime_sec']} - {s2_sum_phases} = {s2_overhead:.3f} s)"),
                ("Runtime_Stage2", "total_stage2_runtime_sec", "sec", s2_t["total_stage2_runtime_sec"], "End-to-end Stage 2 wall-clock runtime"),
                ("Velocity_Stage2", "all_rows_per_sec_total_runtime", "rows/sec", stage2_rt["velocity"]["all_rows_per_sec_total_runtime"], "902,890 total rows / Stage 2 total runtime"),
                ("Velocity_Stage2", "claims_rows_per_sec_write_phase", "rows/sec", stage2_rt["velocity"]["claims_rows_per_sec_write_phase"], "693,603 claim rows / Silver write phase"),
                ("Runtime_Stage3", "feature_agg_sec", "sec", feature_agg_sec, "Spark aggregation: 693,603 claims -> 6,763 providers"),
                ("Runtime_Stage3", "refit_100pct_train_sec", "sec", refit_sec, f"Refit {best_full_name} & {paired_ratio_name} on 5,410 providers"),
                ("Runtime_Stage3", "test_batch_predict_sec", "sec", test_pred_sec, "Batch scoring 1,353 unlabeled Test providers"),
                ("Runtime_Stage3", "total_stage3_runtime_sec", "sec", total_s3_sec, "Stage 3 end-to-end runtime up to Gold export"),
                ("Velocity_Stage3", "claims_to_features_rows_per_sec", "rows/sec", round(693_603 / feature_agg_sec, 2) if feature_agg_sec > 0 else 0.0, "693,603 Silver claim rows aggregated per second"),
            ]
            return pd.DataFrame(rows_pm, columns=["category", "metric_name", "unit", "value", "stage_note"])

        pm_path = GOLD_DIR / "fact_pipeline_metrics.csv"
        build_pipeline_metrics_df(dir_size_bytes(GOLD_DIR), stage3_elapsed_so_far).to_csv(pm_path, index=False, encoding="utf-8")
        # Rewrite once with final inclusive Gold size.
        final_gold_bytes = dir_size_bytes(GOLD_DIR)
        build_pipeline_metrics_df(final_gold_bytes, stage3_elapsed_so_far).to_csv(pm_path, index=False, encoding="utf-8")
        final_gold_bytes = dir_size_bytes(GOLD_DIR)

        # ------------------------------------------------------------------
        # 9. GENERATE 6 DIAGNOSTIC PLOTS (200 DPI)
        # ------------------------------------------------------------------
        print("\n=== [9] Generating 6 Diagnostic Plots (200 DPI) ===")
        plot_roc_pr_curves(y_val, val_scores_map, PLOTS_DIR / "roc_pr_curves.png")
        plot_confusion_matrices(best_full_name, cm_full_050, cm_full_top, PLOTS_DIR / "confusion_matrix_best_model.png")
        plot_feature_importance_rf(fi_df, PLOTS_DIR / "feature_importance_rf.png")
        plot_fairness_by_volume_bin(fairness_df, best_full_name, paired_ratio_name, PLOTS_DIR / "fairness_fpr_by_volume_bin.png")
        plot_threshold_tradeoff(curve_df, t_op, best_full_name, PLOTS_DIR / "threshold_tradeoff.png")
        plot_volume_comparison(
            bytes_to_mib(raw_bytes),
            bytes_to_mib(silver_bytes),
            bytes_to_mib(final_gold_bytes),
            stage2_rt["storage_comparison"]["raw_to_silver_ratio"],
            stage2_rt["storage_comparison"]["space_saved_pct"],
            PLOTS_DIR / "volume_csv_vs_parquet.png",
        )
        print(f"  Plots saved in {PLOTS_DIR} (6 PNG files).")

        # Save mllib_results.json
        total_stage3_sec = round(time.perf_counter() - t_total_start, 3)
        top10_rf_full = (
            fi_df[(fi_df["model_name"] == "PySpark_RF_Full") & (fi_df["metric_type"] == "gini_importance")]
            .head(10)
            .to_dict(orient="records")
        )
        top5_test_preview = (
            prov_scores_df[prov_scores_df["score_origin"] == "test_batch_unlabeled"]
            .sort_values("audit_priority_score", ascending=False)
            .head(5)[["Provider", "audit_priority_score", "ratio_only_score", "audit_priority_tier", "n_claims", "service_type", "top_risk_reason"]]
            .to_dict(orient="records")
        )

        mllib_results: dict[str, Any] = {
            "project": "ClaimLens",
            "stage": "Stage 3 - Features, PySpark MLlib, Benchmark, M14 Fairness & Gold Layer",
            "status": "PASS",
            "spark_ui_url": ui_url,
            "versions": {
                "python": sys.version.split()[0],
                "pyspark": pyspark.__version__,
                "numpy": np.__version__,
                "pandas": pd.__version__,
                "scikit_learn": sklearn.__version__,
                "matplotlib": matplotlib.__version__,
            },
            "random_seed": RANDOM_SEED,
            "monetary_unit_label": MONETARY_UNIT_LABEL,
            "governance_notes": {
                "excluded_from_ml_features": ["BeneID (85.12% train/test patient overlap anti-leakage)", "Race (audit-only, M14 non-discrimination)"],
                "rmse_note": "RMSE (mentioned in general Module 11 materials) is a regression metric and is therefore not used for this binary classification task.",
                "dup_event_pattern_note": "is_dup_event_pattern marks all rows in duplicate (split, BeneID, Provider, ClaimStartDt, ClaimEndDt, InscClaimAmtReimbursed) groups: flagged_rows (162 Train / 48 Test) vs extra_rows=SUM(cnt-1) (81 Train / 24 Test).",
                "stage2_overhead_note": f"Stage 2 total_stage2_runtime_sec ({s2_t['total_stage2_runtime_sec']}s) minus sum of 4 phases ({s2_sum_phases}s) = {s2_overhead:.3f}s JVM startup/cleanup overhead.",
                "sklearn_lr_regularization_note": "Sklearn_LR_Full uses C=1.0 (default L2 strength) with class_weight='balanced', whereas PySpark_LR_Full uses regParam=0.05 with explicit inverse-frequency weights; regularization strengths are not mathematically identical and are reported transparently.",
                "scalability_note": "On ~4,327 aggregated provider rows scikit-learn can train faster because PySpark incurs JVM/Catalyst/task-scheduling overhead. PySpark is retained for processing all 693,603 raw claim rows (902,890 total rows) and provides a horizontally extensible architecture (no TB/PB claim is made).",
            },
            "feature_groups": {
                "RATIO_RATE_FEATURES_count": len(RATIO_RATE_FEATURES),
                "RATIO_RATE_FEATURES": RATIO_RATE_FEATURES,
                "VOLUME_SCALE_FEATURES_count": len(VOLUME_SCALE_FEATURES),
                "VOLUME_SCALE_FEATURES": VOLUME_SCALE_FEATURES,
            },
            "split_and_weights": {
                "train80_rows": n_train80,
                "train80_class_counts": {str(k): v for k, v in counts_80.items()},
                "train80_positive_rate_pct": round(counts_80[1] / n_train80 * 100.0, 4),
                "train80_class_weights": {str(k): v for k, v in weights_80.items()},
                "val20_rows": n_val20,
                "val20_class_counts": {str(k): v for k, v in counts_val.items()},
                "val20_positive_rate_pct": round(counts_val[1] / n_val20 * 100.0, 4),
                "full_train_class_counts": {str(k): v for k, v in counts_full_train.items()},
                "full_train_class_weights": {str(k): v for k, v in weights_full_train.items()},
            },
            "selected_models": {
                "best_full_model": best_full_name,
                "paired_ratio_only_model": paired_ratio_name,
                "selection_criterion": "Highest PR-AUC on unweighted val20 (tie-break: ROC-AUC)",
                "saved_model_path": str(best_model_dir.relative_to(PROJECT_ROOT)).replace("\\", "/"),
            },
            "thresholds": {
                "t_op_full": t_op,
                "t_med_full": t_med,
                "tier_rule": f"High: score >= {t_op}; Medium: {t_med} <= score < {t_op}; Low: score < {t_med}",
                "t_op_ratio_only": t_op_ratio,
                "val20_metrics_at_0_50": cm_full_050,
                "val20_metrics_at_t_op": cm_full_top,
                "pct_val_reimb_flagged_at_0_50": pct_reimb_full_050,
                "pct_val_reimb_flagged_at_t_op": pct_reimb_full_top,
            },
            "model_comparison": model_rows,
            "pyspark_binary_evaluator_crosscheck": spark_eval_crosscheck,
            "test_batch_tier_distribution": {k: int(v) for k, v in test_tier_dist.items()},
            "top5_test_preview": top5_test_preview,
            "top10_rf_full_features": top10_rf_full,
            "fairness_audit_summary_operational_f1": fairness_df[fairness_df["threshold_mode"] == "operational_f1"].astype(object).where(lambda d: pd.notna(d), None).to_dict(orient="records"),
            "storage_mib": {
                "raw_csv_8_files": bytes_to_mib(raw_bytes),
                "silver_parquet_snappy": bytes_to_mib(silver_bytes),
                "gold_powerbi_csv_11_files": bytes_to_mib(final_gold_bytes),
            },
            "timings_sec": {
                "feature_agg_sec": feature_agg_sec,
                "refit_100pct_train_sec": refit_sec,
                "test_batch_predict_sec": test_pred_sec,
                "total_stage3_runtime_sec": total_stage3_sec,
            },
        }
        with (METRICS_DIR / "mllib_results.json").open("w", encoding="utf-8") as f:
            json.dump(mllib_results, f, indent=2, allow_nan=False)

        print(f"\n  Gold Layer size (11 CSV) : {bytes_to_mib(final_gold_bytes):.4f} MiB ({final_gold_bytes:,} bytes)")
        print(f"  Total Stage 3 runtime    : {total_stage3_sec:.3f}s")
        print(f"  Metrics JSON written     : {METRICS_DIR / 'mllib_results.json'}")

        if args.keep_ui_alive:
            print(f"\nSpark Web UI active at: {ui_url} (or http://localhost:4040)")
            input("Spark Web UI aktif — tekan Enter untuk menghentikan...")

    except Exception as exc:
        failures.append(f"Unhandled exception: {type(exc).__name__}: {exc}")
        print("\n--- TRACEBACK ---")
        traceback.print_exc()
    finally:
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
        print("STAGE 3 MLLIB & GOLD LAYER: FAIL")
        for idx, reason in enumerate(failures, start=1):
            print(f"  {idx}. {reason}")
        return 1

    print("STAGE 3 MLLIB & GOLD LAYER: PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

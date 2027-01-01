"""End-to-end orchestration runner for the ClaimLens local Big Data pipeline.

Wraps the actual Stage 1-3 PySpark scripts discovered in src/ in strict
dependency order, then invokes src/verify_outputs.py:
  1. src/00_smoke_test_spark.py   (Environment & raw CSV smoke test)
  2. src/01_ingest_and_veracity.py (Strict ingest, veracity audit, Silver Parquet)
  3. src/02_features_and_mllib.py  (Provider features, MLlib, benchmark, fairness, Gold CSVs, plots)
  verify: src/verify_outputs.py    (Automated checks -> verification_report.json/.md)

Note: Power BI Desktop GUI refresh (.pbix/.pbip) and manual screenshot exports
are NOT executed headless by this script; those artifacts are validated on disk
by src/verify_outputs.py.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SILVER_DIR = PROJECT_ROOT / "data" / "silver"
GOLD_DIR = PROJECT_ROOT / "data" / "gold_powerbi"
METRICS_DIR = PROJECT_ROOT / "outputs" / "metrics"
MODELS_DIR = PROJECT_ROOT / "outputs" / "models"
PLOTS_DIR = PROJECT_ROOT / "outputs" / "plots"
LOGS_DIR = PROJECT_ROOT / "outputs" / "logs"
MANIFEST_PATH = PROJECT_ROOT / "outputs" / "run_manifest.json"

RAW_CSV_FILES: tuple[str, ...] = (
    "Train-1542865627584.csv",
    "Test-1542969243754.csv",
    "Train_Beneficiarydata-1542865627584.csv",
    "Test_Beneficiarydata-1542969243754.csv",
    "Train_Inpatientdata-1542865627584.csv",
    "Test_Inpatientdata-1542969243754.csv",
    "Train_Outpatientdata-1542865627584.csv",
    "Test_Outpatientdata-1542969243754.csv",
)

GOLD_CSVS: tuple[str, ...] = (
    "dim_provider.csv",
    "fact_provider_scores.csv",
    "fact_state_service_summary.csv",
    "fact_monthly_trends.csv",
    "fact_model_comparison.csv",
    "fact_threshold_curve.csv",
    "fact_confusion_matrix.csv",
    "fact_feature_importance.csv",
    "fact_fairness_audit.csv",
    "fact_veracity_summary.csv",
    "fact_pipeline_metrics.csv",
)

DIAG_PLOTS: tuple[str, ...] = (
    "roc_pr_curves.png",
    "confusion_matrix_best_model.png",
    "feature_importance_rf.png",
    "fairness_fpr_by_volume_bin.png",
    "threshold_tradeoff.png",
    "volume_csv_vs_parquet.png",
)


def build_stages() -> list[dict[str, Any]]:
    return [
        {
            "key": "1",
            "name": "Stage 1 - PySpark Smoke Test",
            "script": PROJECT_ROOT / "src" / "00_smoke_test_spark.py",
            "requires_spark": True,
            "inputs": [RAW_DIR / f for f in RAW_CSV_FILES],
            "outputs": [],  # Diagnostic only; cleans temp parquet after test.
        },
        {
            "key": "2",
            "name": "Stage 2 - Ingest, Veracity Audit & Silver Parquet",
            "script": PROJECT_ROOT / "src" / "01_ingest_and_veracity.py",
            "requires_spark": True,
            "inputs": [RAW_DIR / f for f in RAW_CSV_FILES],
            "outputs": [
                SILVER_DIR / "providers_labels.parquet",
                SILVER_DIR / "beneficiaries_clean.parquet",
                SILVER_DIR / "claims_enriched.parquet",
                METRICS_DIR / "veracity_summary.json",
                METRICS_DIR / "veracity_missingness.csv",
                METRICS_DIR / "stage2_ingest_runtime.json",
            ],
        },
        {
            "key": "3",
            "name": "Stage 3 - Features, MLlib, Benchmark, Fairness & Gold Layer",
            "script": PROJECT_ROOT / "src" / "02_features_and_mllib.py",
            "requires_spark": True,
            "inputs": [
                SILVER_DIR / "providers_labels.parquet",
                SILVER_DIR / "beneficiaries_clean.parquet",
                SILVER_DIR / "claims_enriched.parquet",
                METRICS_DIR / "veracity_summary.json",
                METRICS_DIR / "stage2_ingest_runtime.json",
            ],
            "outputs": [
                *[GOLD_DIR / f for f in GOLD_CSVS],
                METRICS_DIR / "mllib_results.json",
                MODELS_DIR / "claimlens_best_model",
                *[PLOTS_DIR / p for p in DIAG_PLOTS],
            ],
        },
        {
            "key": "verify",
            "name": "Stage 5 - Automated Verification (verify_outputs.py)",
            "script": PROJECT_ROOT / "src" / "verify_outputs.py",
            "requires_spark": False,
            "inputs": [RAW_DIR, SILVER_DIR, GOLD_DIR, PROJECT_ROOT / "dashboard", PROJECT_ROOT / "docs"],
            "outputs": [
                PROJECT_ROOT / "outputs" / "verification_report.json",
                PROJECT_ROOT / "outputs" / "verification_report.md",
            ],
        },
    ]


def path_non_empty(path: Path) -> bool:
    if not path.exists():
        return False
    if path.is_file():
        return path.stat().st_size > 0
    return any(p.is_file() and p.stat().st_size > 0 for p in path.rglob("*"))


def check_prerequisites(python_exe: str, needs_spark: bool) -> list[str]:
    warnings: list[str] = []
    missing_raw = [f for f in RAW_CSV_FILES if not (RAW_DIR / f).is_file()]
    if missing_raw:
        warnings.append(f"MISSING raw CSV files ({len(missing_raw)}): {missing_raw}")

    if not Path(python_exe).is_file():
        warnings.append(f"Python executable not found: {python_exe}")

    try:
        usage = shutil.disk_usage(PROJECT_ROOT)
        free_gib = usage.free / (1024 ** 3)
        print(f"  Disk free space : {free_gib:.2f} GiB at {PROJECT_ROOT.drive or PROJECT_ROOT}")
        if needs_spark and free_gib < 2.0:
            warnings.append(f"Low disk free space for Spark temp/Parquet: {free_gib:.2f} GiB (< 2.0 GiB)")
    except Exception as exc:
        warnings.append(f"Could not inspect disk space: {exc}")

    if needs_spark:
        java_home = os.environ.get("JAVA_HOME", "")
        hadoop_home = os.environ.get("HADOOP_HOME", "")
        if not java_home or not Path(java_home).is_dir():
            warnings.append(f"JAVA_HOME missing or invalid for Spark execution: '{java_home}'")
        if not hadoop_home or not (Path(hadoop_home) / "bin" / "winutils.exe").is_file():
            warnings.append(f"HADOOP_HOME/bin/winutils.exe not found (HADOOP_HOME='{hadoop_home}')")

        # Warn if interpreter minor version is not 3.11 for PySpark 3.5.x
        try:
            res = subprocess.run(
                [python_exe, "-c", "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}')"],
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            py_ver = res.stdout.strip()
            print(f"  Python version  : {py_ver} ({python_exe})")
            if not py_ver.startswith("3.11."):
                warnings.append(f"PySpark 3.5.x in ClaimLens expects Python 3.11.x, found {py_ver}")
        except Exception as exc:
            warnings.append(f"Could not verify Python version: {exc}")
    else:
        print(f"  Python exe      : {python_exe} (Spark not required for verify-only)")

    print("  NOTE            : Power BI Desktop GUI refresh (.pbix/.pbip) and manual screenshot exports are NOT executed headless.")
    return warnings


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ClaimLens reproducible pipeline orchestrator (Stages 1-3 + verify_outputs)."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show planned stages, inputs/outputs, and commands without running subprocesses or writing logs/manifest.",
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Skip Stages 1-3 and run src/verify_outputs.py only.",
    )
    parser.add_argument(
        "--from-stage",
        choices=["1", "2", "3", "verify"],
        default="1",
        help="Start execution at the specified stage (default: 1).",
    )
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip stages whose primary output artifacts already exist and are non-empty.",
    )
    parser.add_argument(
        "--python",
        default=sys.executable,
        help="Python interpreter path to execute stages (default: current sys.executable).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    all_stages = build_stages()

    if args.verify_only:
        selected = [s for s in all_stages if s["key"] == "verify"]
        mode = "verify-only"
    else:
        order = [s["key"] for s in all_stages]
        start_idx = order.index(args.from_stage)
        selected = all_stages[start_idx:]
        mode = f"from-stage-{args.from_stage}"

    if args.dry_run:
        mode = f"dry-run ({mode})"

    needs_spark = any(s["requires_spark"] for s in selected)
    print(f"=== ClaimLens Pipeline Orchestrator [{mode}] ===")
    print(f"Project root    : {PROJECT_ROOT}")
    print("\n--- Prerequisite Checks ---")
    prereq_warnings = check_prerequisites(args.python, needs_spark=needs_spark)
    for w in prereq_warnings:
        print(f"  [WARN] {w}")

    print("\n--- Execution Plan ---")
    for s in selected:
        script_rel = s["script"].relative_to(PROJECT_ROOT)
        cmd_str = f'"{args.python}" "{script_rel}"'
        skip_flag = bool(args.skip_existing and s["outputs"] and all(path_non_empty(o) for o in s["outputs"]))
        status_hint = "SKIP (outputs exist)" if skip_flag else ("RUN" if not args.dry_run else "PLAN")
        print(f"  [{s['key']}] {s['name']} -> {status_hint}")
        print(f"      cmd     : {cmd_str}")
        print(f"      inputs  : {len(s['inputs'])} item(s) (first: {s['inputs'][0].relative_to(PROJECT_ROOT)})")
        if s["outputs"]:
            print(f"      outputs : {len(s['outputs'])} item(s) (first: {s['outputs'][0].relative_to(PROJECT_ROOT)})")
        else:
            print("      outputs : (diagnostic only; no persistent artifact)")

    if args.dry_run:
        print("\nDRY-RUN complete. No subprocess executed; no log or manifest written.")
        return 0

    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = LOGS_DIR / f"run_pipeline_{ts}.log"
    run_start = time.perf_counter()

    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"

    stage_records: list[dict[str, Any]] = []
    overall_rc = 0

    with log_path.open("w", encoding="utf-8", newline="\n") as log_file:
        log_file.write(f"ClaimLens run_pipeline.py | timestamp={ts} | mode={mode}\n")
        log_file.write(f"Project root: {PROJECT_ROOT}\nPython: {args.python}\n")
        for w in prereq_warnings:
            log_file.write(f"[WARN] {w}\n")

        for s in selected:
            script_path: Path = s["script"]
            if args.skip_existing and s["outputs"] and all(path_non_empty(o) for o in s["outputs"]):
                msg = f"\n>>> [{s['key']}] SKIPPED (existing outputs non-empty): {s['name']}"
                print(msg)
                log_file.write(msg + "\n")
                stage_records.append(
                    {
                        "stage_key": s["key"],
                        "name": s["name"],
                        "script": str(script_path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                        "status": "SKIPPED",
                        "return_code": 0,
                        "elapsed_sec": 0.0,
                    }
                )
                continue

            if not script_path.is_file():
                msg = f"\n>>> [{s['key']}] FAIL (script missing): {script_path}"
                print(msg)
                log_file.write(msg + "\n")
                overall_rc = 1
                stage_records.append(
                    {
                        "stage_key": s["key"],
                        "name": s["name"],
                        "script": str(script_path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                        "status": "MISSING_SCRIPT",
                        "return_code": 1,
                        "elapsed_sec": 0.0,
                    }
                )
                break

            header = f"\n>>> [{s['key']}] RUNNING: {s['name']}"
            print(header)
            log_file.write(header + "\n")
            log_file.flush()

            t0 = time.perf_counter()
            proc = subprocess.run(
                [args.python, str(script_path)],
                cwd=str(PROJECT_ROOT),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
            elapsed = round(time.perf_counter() - t0, 3)

            if proc.stdout:
                print(proc.stdout, end="" if proc.stdout.endswith("\n") else "\n")
                log_file.write(proc.stdout)
                if not proc.stdout.endswith("\n"):
                    log_file.write("\n")
            log_file.flush()

            status = "PASS" if proc.returncode == 0 else "FAIL"
            stage_records.append(
                {
                    "stage_key": s["key"],
                    "name": s["name"],
                    "script": str(script_path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                    "status": status,
                    "return_code": int(proc.returncode),
                    "elapsed_sec": elapsed,
                }
            )
            if proc.returncode != 0:
                overall_rc = proc.returncode
                break

    total_elapsed = round(time.perf_counter() - run_start, 3)
    manifest = {
        "project": "ClaimLens",
        "timestamp": dt.datetime.now().isoformat(timespec="seconds"),
        "mode": mode,
        "python_executable": args.python,
        "project_root": str(PROJECT_ROOT),
        "log_file": str(log_path.relative_to(PROJECT_ROOT)).replace("\\", "/"),
        "status": "PASS" if overall_rc == 0 else "FAIL",
        "return_code": int(overall_rc),
        "elapsed_sec": total_elapsed,
        "prerequisite_warnings": prereq_warnings,
        "manual_gui_note": "Power BI Desktop GUI refresh (.pbix/.pbip) and screenshot exports are outside headless execution.",
        "stages": stage_records,
    }
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    print(f"\nLog written      : {log_path}")
    print(f"Manifest written : {MANIFEST_PATH}")
    print(f"Pipeline status  : {manifest['status']} (exit={overall_rc}, elapsed={total_elapsed:.3f}s)")
    return overall_rc


if __name__ == "__main__":
    raise SystemExit(main())

# ClaimLens — Laporan Verifikasi Otomatis (Tahap 5)

- **Waktu Verifikasi:** `2027-01-01T19:57:34`
- **Status Keseluruhan:** **`PASS`** (`PASS=45`, `WARN=3`, `FAIL=0`)
- **Storage Aktual:** Raw `117.9353 MiB` → Silver `30.8487 MiB` (`73.84%` hemat) → Gold `3.0422 MiB`

| Status | Bagian | Pemeriksaan | Detail |
| :---: | --- | --- | --- |
| **PASS** | Bronze | Raw CSV file count | Exact 8 immutable CSV files present (117.94 MiB) |
| **PASS** | Bronze | Raw CSV total rows | 902,890 rows across 8 readable CSVs |
| **PASS** | Bronze | Raw CSV disk size | 117.9353 MiB (123,664,082 bytes) |
| **PASS** | Bronze | SHA-256 baseline captured | Recorded 8 SHA-256 baselines in verification_report.json (first run) |
| **PASS** | Silver | Parquet datasets exist | 3 Silver Parquet directories non-empty (30.8487 MiB) |
| **PASS** | Silver | Bronze->Silver compression | 73.84% saved (117.94 -> 30.85 MiB) |
| **PASS** | Silver | DiagnosisGroupCode dtype | Preserved as string |
| **PASS** | Silver | ClmProcedureCode_6 dropped | Absent from claims_enriched.parquet schema |
| **PASS** | Gold | dim_provider.csv | 6,763 rows x 40 cols (2,465,263 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_provider_scores.csv | 6,763 rows x 11 cols (696,004 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_state_service_summary.csv | 204 rows x 7 cols (6,889 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_monthly_trends.csv | 54 rows x 6 cols (2,276 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_model_comparison.csv | 7 rows x 18 cols (1,018 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_threshold_curve.csv | 17 rows x 11 cols (1,086 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_confusion_matrix.csv | 4 rows x 11 cols (393 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_feature_importance.csv | 89 rows x 7 cols (8,140 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_fairness_audit.csv | 32 rows x 17 cols (3,585 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_veracity_summary.csv | 30 rows x 4 cols (3,672 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_pipeline_metrics.csv | 17 rows x 5 cols (1,665 B), UTF-8 dot-decimal, 0 Inf |
| **PASS** | Gold | fact_provider_scores splits & nulls | origins={'train_fit_reference': 4327, 'test_batch_unlabeled': 1353, 'train_val_holdout': 1083}; historic_audit_flag null=1,353 (test only) |
| **PASS** | Gold | fact_monthly_trends date range | 2008-11-01 to 2009-12-01 (14 unique months) |
| **PASS** | Gold | No Race / BeneID in ML features | Absent from dim_provider.csv and fact_feature_importance.csv |
| **PASS** | Gold | fact_fairness_audit expected nulls | 3 precision nulls exclusively on volume_bin='1-10' (n_flagged=0) |
| **PASS** | Reconcile | Total claims, MU & IP share | claims=693,603, total_reimb=689,404,380.00 MU, IP_share=73.22% |
| **PASS** | Reconcile | Test batch tiers, coverage & top-1 | tiers={'Low': 1096, 'Medium': 136, 'High': 121}, test_claims=135,392, high_claims=51,042, high_MU=80,390,290 (60.51%), top1=PRV53866 (0.9775, 859 claims) |
| **PASS** | Reconcile | PySpark_RF_Full AUC metrics | PR-AUC=0.6710, ROC-AUC=0.9406 |
| **PASS** | Reconcile | Confusion matrix algebra | All 4 rows sum to 1,083 and precision/recall/F1/accuracy reconcile within 1e-3 |
| **PASS** | Reconcile | Expected CM cells & FP reduction | RF_Full t_op=0.70 F1=0.6439, FP 80->37 (53.75% reduction) |
| **PASS** | Reconcile | Veracity invariant assertions | All 6 veracity invariants match |
| **PASS** | Reconcile | Pipeline metrics compression | CSV=73.84% vs disk=73.84% (raw=117.94 MiB, silver=30.85 MiB) |
| **PASS** | PowerBI | ClaimLens_Dashboard.pbix | Exists (1,551,265 bytes) |
| **PASS** | PowerBI | ClaimLens_Theme.json | Valid JSON (2,168 bytes) |
| **PASS** | PowerBI | ClaimLens_Dashboard.pbip | Exists (191 bytes) |
| **PASS** | PowerBI | Timestamp sync (.pbix vs .pbip) | .pbix (2027-01-01 19:53:52) >= .pbip (2027-01-01 19:39:55) |
| **PASS** | Screenshots | pbi_power_query.png | Valid PNG (1919x1079 px, 226,517 B) |
| **WARN** | Screenshots | pbi_model_view.png | Valid PNG (1915x402 px, 90,137 B) — wide crop with height < 500 px |
| **PASS** | Screenshots | pbi_page1_overview.png | Valid PNG (1919x1079 px, 192,882 B) |
| **PASS** | Screenshots | pbi_page2_queue.png | Valid PNG (1919x1079 px, 275,203 B) |
| **PASS** | Screenshots | pbi_page3_eval_fairness.png | Valid PNG (1919x1079 px, 245,967 B) |
| **PASS** | Diagrams | claimlens_architecture.drawio | Valid XML, 61 mxCells, 9 edges, 0 broken refs, 0 dup IDs |
| **PASS** | Diagrams | claimlens_star_schema.drawio | Valid XML, 36 mxCells, 9 edges, 0 broken refs, 0 dup IDs |
| **PASS** | PBIP_Sync | Report JSON files valid UTF-8 | 54 JSON files parsed |
| **PASS** | PBIP_Sync | Page 2 test_batch_unlabeled filter | Active page-level filter verified |
| **PASS** | PBIP_Sync | _Measures count == 34 | Found 34 measures in _Measures.tmdl |
| **PASS** | PBIP_Sync | 4 sortByColumn bindings | volume_bin->volume_bin_sort(PQ), service_type->service_type_sort(PQ), audit_priority_tier->tier_sort(PQ), group_value->group_value_sort(PQ) |
| **WARN** | Hygiene | Unused Table.tmdl present | Empty leftover calculated table exists in SemanticModel (left untouched for user decision) |
| **WARN** | Hygiene | _backup_report_initial/ present | Initial PBIR backup folder still exists in dashboard/pbip_test/ (gitignored, left untouched for user decision) |
| **PASS** | Ethics_M14 | Neutral terminology scan | 0 violations across 57 files + 2 Gold CSVs (4 authorized 'Not Proven Fraud' disclaimer hits) |

> *Catatan M14:* Skor sistem merupakan sinyal prioritas audit historis (*Requires Human Auditor Review*), bukan penentuan hukum. Metrik `RMSE` tidak dipakai karena tugas klasifikasi biner. Seluruh nilai uang memakai satuan `monetary units` (`MU`).

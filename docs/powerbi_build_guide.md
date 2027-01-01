# Panduan Pembangunan Dashboard Power BI Desktop — ClaimLens

**Mata Kuliah:** IFB-451 Big Data (2026/2027) — ITENAS Bandung  
**Sistem:** ClaimLens (`Option B: New System`)  
**Studi Kasus:** CS8 — Healthcare Claims Anomalies and Audit Prioritisation  
**Modul Inti:** M11 (Spark MLlib) · M13 (Microsoft Power BI Desktop) · M14 (Ethics & Privacy)  
**Tema Kustom:** `dashboard/ClaimLens_Theme.json` (`View → Themes → Browse for themes`)  
**Sumber Data Gold Layer:** `data/gold_powerbi/` (11 file CSV, total **3.0422 MiB** / **3,189,991 bytes**, UTF-8, desimal titik `.`)  
**Acuan Metrik Terbaru:** Run `--keep-ui-alive` pada `outputs/metrics/mllib_results.json`, `outputs/metrics/stage2_ingest_runtime.json`, dan `outputs/metrics/veracity_summary.json`

> **Catatan Etika & Satuan (M14):** Seluruh skor pada dashboard adalah **audit priority signal** berbasis data historis ter-deidentifikasi (*Requires Human Auditor Review*). Seluruh nilai uang ditampilkan sebagai **monetary units** (MU) karena file CSV sumber tidak mencantumkan kode mata uang resmi.

---

## 1. Pengaturan Awal & Parameter Portability (*Repeatability* 25%)

### 1.1 Set Locale Import ke English (United States)
Karena seluruh 11 CSV memakai desimal titik (`.`), pengaturan lokal Windows Indonesia (koma `,`) dapat merusak angka desimal jika tidak dikunci.

1. Buka Power BI Desktop → buat file baru (`File → Save As` ke `dashboard/ClaimLens_Dashboard.pbix`).
2. Masuk ke **`File → Options and settings → Options`**.
3. Di bawah **`CURRENT FILE → Regional Settings`**, ubah **`Locale for import`** menjadi **`English (United States)`**.
4. Klik **OK**.

### 1.2 Import Tema Kustom `ClaimLens_Theme.json`
1. Buka tab **`View → Themes → Browse for themes`**.
2. Pilih `D:\My Coding\tubes\claimlens-bigdata\dashboard\ClaimLens_Theme.json`.
3. Palet ramah buta warna otomatis aktif: Navy `#1B365D`, Slate `#5B7C99`, Amber `#D97706`, Teal `#0F766E`, Cool Gray `#94A3B8`, Soft Amber `#F59E0B`, Charcoal `#1E293B`, Soft Slate `#F8FAFC`, font `Segoe UI`.

### 1.3 Buat Power Query Parameter `pGoldPath`
Agar file `.pbix` dapat dibuka anggota tim lain cukup dengan mengubah **satu parameter** (tanpa mengedit 11 query satu per satu):

1. Klik **`Home → Transform data`** untuk membuka Power Query Editor.
2. Klik **`Manage Parameters → New Parameter`**.
3. Isi:
   - **Name:** `pGoldPath`
   - **Type:** `Text`
   - **Suggested Values:** `Any value`
   - **Current Value:** `D:\My Coding\tubes\claimlens-bigdata\data\gold_powerbi`
4. Klik **OK**.

### 1.4 Template Power Query (M) Siap Tempel
Buat query baru via **`New Source → Blank Query → Advanced Editor`**, ganti nama file & daftar tipe kolom sesuai Bagian 2:

```powerquery
let
    Source = Csv.Document(
        File.Contents(Text.TrimEnd(pGoldPath, "\") & "\fact_provider_scores.csv"),
        [Delimiter = ",", Columns = 11, Encoding = 65001, QuoteStyle = QuoteStyle.Csv]
    ),
    PromotedHeaders = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    TypedTable = Table.TransformColumnTypes(
        PromotedHeaders,
        {
            {"Provider", type text},
            {"dataset_split", type text},
            {"score_origin", type text},
            {"audit_priority_score", type number},
            {"audit_priority_flag", Int64.Type},
            {"audit_priority_tier", type text},
            {"ratio_only_score", type number},
            {"ratio_only_flag", Int64.Type},
            {"historic_audit_flag", Int64.Type},
            {"score_delta_full_minus_ratio", type number},
            {"top_risk_reason", type text}
        },
        "en-US"
    )
in
    TypedTable
```

> **Tip cepat:** Duplikasi query yang sudah jadi, lalu ubah nama file, jumlah `Columns`, dan daftar `Table.TransformColumnTypes(..., "en-US")`. Nilai kosong pada `historic_audit_flag` (`1,353` baris `test`) dan `fact_fairness_audit[precision]` (`3` baris `1-10` dengan penyebut `0`) **wajib tetap `null`** — jangan di-*Replace Values* menjadi `0`.

---

## 2. Daftar 11 Query & Tipe Data Wajib di Power Query

| # | Nama Query (= nama CSV tanpa `.csv`) | Baris | Cols | Kolom Kunci | Tipe Data Eksplisit Wajib (`"en-US"`) | Catatan Penting |
| --- | --- | ---: | ---: | --- | --- | --- |
| 1 | `dim_provider` | 6,763 | 40 | `Provider` | `Provider`, `dataset_split`, `service_type`, `volume_bin`, `primary_state_code` = **Text**; 32 fitur ML + `ip_reimb_total`, `op_reimb_total`, `total_deductible` = **Decimal Number** (`type number`) | Jangan ubah `primary_state_code` jadi angka (`Summarize = Don't summarize`); `BeneID` & `Race` tidak ada di file ini |
| 2 | `fact_provider_scores` | 6,763 | 11 | `Provider` | `Provider`, `dataset_split`, `score_origin`, `audit_priority_tier`, `top_risk_reason` = **Text**; `audit_priority_score`, `ratio_only_score`, `score_delta_full_minus_ratio` = **Decimal Number**; `audit_priority_flag`, `ratio_only_flag`, `historic_audit_flag` = **Whole Number (`Int64.Type`, nullable)** | `historic_audit_flag` memiliki **1,353 null** (`test_batch_unlabeled`); **JANGAN** ganti null menjadi `0`! |
| 3 | `fact_state_service_summary` | 204 | 7 | `(dataset_split, primary_state_code, claim_type)` | `dataset_split`, `primary_state_code`, `claim_type` = **Text**; `n_claims`, `n_unique_bene`, `n_providers` = **Whole Number**; `total_reimb` = **Decimal Number** | Berisi 52 kode `primary_state_code` (`1`–`54`, tanpa `40` & `48`) |
| 4 | `fact_monthly_trends` | 54 | 6 | `(claim_year_month, dataset_split, claim_type)` | `claim_year_month` = **Date (`type date`)**; `dataset_split`, `claim_type` = **Text**; `n_claims`, `n_unique_bene` = **Whole Number**; `total_reimb` = **Decimal Number** | Rentang `2008-11-01` s.d. `2009-12-01` (14 bulan unik; `2008-11-01` hanya ada `IP`, sehingga `IP=28`, `OP=26`) |
| 5 | `fact_model_comparison` | 7 | 18 | `model_name` | `model_name`, `framework`, `feature_set` = **Text**; `n_features`, `tp`, `fp`, `tn`, `fn` = **Whole Number**; `threshold`, `accuracy`, `precision`, `recall`, `f1`, `roc_auc`, `pr_auc`, `train_time_sec`, `predict_time_sec`, `train_rows_per_sec` = **Decimal Number** | Disconnected (Halaman 3) |
| 6 | `fact_threshold_curve` | 17 | 11 | `threshold` | `tp`, `fp`, `tn`, `fn`, `n_flagged` = **Whole Number**; `threshold`, `precision`, `recall`, `f1`, `pct_flagged`, `pct_val_reimb_flagged` = **Decimal Number** | Disconnected (Halaman 3); `pct_flagged` & `pct_val_reimb_flagged` sudah dalam skala **0–100** (bukan `0–1`!) |
| 7 | `fact_confusion_matrix` | 4 | 11 | `(model_name, threshold_label)` | `model_name`, `threshold_label` = **Text**; `tp`, `fp`, `tn`, `fn` = **Whole Number**; `threshold_value`, `accuracy`, `precision`, `recall`, `f1` = **Decimal Number** | Disconnected (Halaman 3) |
| 8 | `fact_feature_importance` | 89 | 7 | `(model_name, feature_name)` | `model_name`, `feature_set`, `metric_type`, `feature_name`, `feature_group` = **Text**; `value`, `abs_value` = **Decimal Number** | Disconnected (Halaman 3); terdiri dari 32 `RF_Full` + 25 `RF_RatioOnly` + 32 `LR_Full` |
| 9 | `fact_fairness_audit` | 32 | 17 | `(model_variant, threshold_mode, group_type, group_value)` | `model_variant`, `threshold_mode`, `group_type`, `group_value` = **Text**; `n_providers`, `n_actual_pos`, `n_flagged`, `tp`, `fp`, `tn`, `fn` = **Whole Number**; `threshold_value`, `actual_positive_rate`, `predicted_flag_rate`, `tpr_recall`, `fpr`, `precision` = **Decimal Number** | Disconnected (Halaman 3); `precision` memiliki **3 null** pada bin `1-10` karena `n_flagged = 0` — biarkan null |
| 10 | `fact_veracity_summary` | 30 | 4 | `(category, metric_name)` | Seluruh 4 kolom (`category`, `metric_name`, `metric_value`, `audit_note`) = **Text** | Disconnected (Halaman 3) |
| 11 | `fact_pipeline_metrics` | 17 | 5 | `(category, metric_name)` | `category`, `metric_name`, `unit`, `stage_note` = **Text**; `value` = **Decimal Number** | Disconnected (Halaman 3); `total_stage3_runtime_sec = 60.422 s` (s.d. ekspor Gold), sedangkan `mllib_results.json = 62.215 s` (termasuk 6 PNG, selisih `1.793 s`) |

### 2.1 Helper Sort Columns (Wajib Agar Urutan Sumbu Tidak Acak Alfabet)
Tambahkan melalui **`Table tools → New column`** (DAX Calculated Column) atau **`Add Column → Conditional Column`** di Power Query, lalu aktifkan **`Column tools → Sort by column`**:

```dax
-- Pada tabel: dim_provider
volume_bin_sort =
SWITCH(
    dim_provider[volume_bin],
    "1-10", 1,
    "11-50", 2,
    "51-200", 3,
    "201-1000", 4,
    ">1000", 5,
    99
)

service_type_sort =
SWITCH(
    dim_provider[service_type],
    "Both", 1,
    "IP_only", 2,
    "OP_only", 3,
    99
)

-- Pada tabel: fact_provider_scores
tier_sort =
SWITCH(
    fact_provider_scores[audit_priority_tier],
    "High", 1,
    "Medium", 2,
    "Low", 3,
    99
)

-- Opsional pada tabel: fact_fairness_audit (agar sumbu X volume_bin di Halaman 3 urut!)
group_value_sort =
SWITCH(
    fact_fairness_audit[group_value],
    "1-10", 1,
    "11-50", 2,
    "51-200", 3,
    "201-1000", 4,
    ">1000", 5,
    "Both", 6,
    "IP_only", 7,
    "OP_only", 8,
    99
)
```

Setelah dibuat, lakukan pengaturan **`Sort by column`**:
- `dim_provider[volume_bin]` → Sort by **`volume_bin_sort`**
- `dim_provider[service_type]` → Sort by **`service_type_sort`**
- `fact_provider_scores[audit_priority_tier]` → Sort by **`tier_sort`**
- `fact_fairness_audit[group_value]` → Sort by **`group_value_sort`** *(opsional)*

*(Tip tambahan: ubah `Summarization` menjadi `Don't summarize` pada `primary_state_code`, `historic_audit_flag`, `audit_priority_flag`, `ratio_only_flag`, serta seluruh kolom `*_sort`.)*

---

## 3. Arsitektur Star Schema Bebas Ambiguitas (`Model View`)

### 3.1 Buat 3 Conformed Dimensions (DAX Calculated Tables)
Masuk ke **`Modeling → New table`** dan tempel satu per satu agar `dataset_split`, `claim_type`, dan `primary_state_code` memfilter seluruh tabel fakta Halaman 1–2 secara bersih tanpa *Many-to-Many*:

```dax
dim_dataset_split =
DISTINCT(
    UNION(
        SELECTCOLUMNS(dim_provider, "dataset_split", dim_provider[dataset_split]),
        SELECTCOLUMNS(fact_state_service_summary, "dataset_split", fact_state_service_summary[dataset_split]),
        SELECTCOLUMNS(fact_monthly_trends, "dataset_split", fact_monthly_trends[dataset_split])
    )
)

dim_claim_type =
DATATABLE(
    "claim_type", STRING,
    "claim_type_label", STRING,
    {
        { "IP", "Inpatient (IP)" },
        { "OP", "Outpatient (OP)" }
    }
)

dim_state =
DISTINCT(
    UNION(
        SELECTCOLUMNS(dim_provider, "primary_state_code", dim_provider[primary_state_code]),
        SELECTCOLUMNS(fact_state_service_summary, "primary_state_code", fact_state_service_summary[primary_state_code])
    )
)
```

*(Verifikasi: `dim_dataset_split` = 2 baris [`train`, `test`]; `dim_claim_type` = 2 baris [`IP`, `OP`]; `dim_state` = 52 baris [`1`–`54`, tanpa `40` & `48`].)*

### 3.2 Tabel Relasi Resmi (Bebas *Many-to-Many* & Bebas Jalur Sirkular)

| # | From Table (One Side) | To Table (Many/One Side) | Cardinality | Cross-Filter Direction | Active |
| --- | --- | --- | :---: | :---: | :---: |
| 1 | `dim_provider[Provider]` | `fact_provider_scores[Provider]` | `1 : 1` *(atau `1 : *`)* | **Single** (`dim_provider → fact_provider_scores`) | Yes |
| 2 | `dim_dataset_split[dataset_split]` | `dim_provider[dataset_split]` | `1 : *` | **Single** | Yes |
| 3 | `dim_dataset_split[dataset_split]` | `fact_state_service_summary[dataset_split]` | `1 : *` | **Single** | Yes |
| 4 | `dim_dataset_split[dataset_split]` | `fact_monthly_trends[dataset_split]` | `1 : *` | **Single** | Yes |
| 5 | `dim_claim_type[claim_type]` | `fact_state_service_summary[claim_type]` | `1 : *` | **Single** | Yes |
| 6 | `dim_claim_type[claim_type]` | `fact_monthly_trends[claim_type]` | `1 : *` | **Single** | Yes |
| 7 | `dim_state[primary_state_code]` | `dim_provider[primary_state_code]` | `1 : *` | **Single** | Yes |
| 8 | `dim_state[primary_state_code]` | `fact_state_service_summary[primary_state_code]` | `1 : *` | **Single** | Yes |

> **Peringatan anti-sirkular:** **JANGAN** menarik garis relasi dari `dim_dataset_split` ke `fact_provider_scores` (karena `dim_dataset_split → dim_provider → fact_provider_scores` sudah ada). Seluruh arah panah mengalir **satu arah dari dimensi ke fakta** (pure DAG — bebas ambiguitas).  
> **Nonaktifkan Auto-Detect** di `File → Options → Data Load → Relationships` sebelum menghubungkan secara manual!

### 3.3 Sketsa ASCII `Model View`

```text
   +---------------------+        +-------------------+        +--------------------+
   |  dim_dataset_split  |        |     dim_state     |        |   dim_claim_type   |
   |  [dataset_split]    |        | [primary_state_..] |        |    [claim_type]    |
   +---------------------+        +-------------------+        +--------------------+
      | (1:*)   | (1:*)  \ (1:*)     | (1:*)    | (1:*)           | (1:*)    | (1:*)
      v         |         \          v          |                 |          |
+-------------+ |          \   +-------------------------------+  |          |
|dim_provider | |           -> |  fact_state_service_summary   |<-+          |
| [Provider]  | |              | (split, state, claim_type)    |             |
+-------------+ |              +-------------------------------+             |
      | (1:1)   |                                                            |
      | Single  +-------------> +-------------------------------+            |
      v                         |     fact_monthly_trends       |<-----------+
+---------------------+         | (year_month, split, claim_tp) |
|fact_provider_scores |         +-------------------------------+
|    [Provider]       |
+---------------------+

   === 7 TABEL DISCONNECTED (SENGAJA TANPA RELASI — HALAMAN 3) ===
   [fact_model_comparison]  [fact_threshold_curve]    [fact_confusion_matrix]
   [fact_feature_importance] [fact_fairness_audit]    [fact_veracity_summary]
   [fact_pipeline_metrics]   [ _Measures (kosong) ]
```

### 3.4 Alasan Arsitektur 7 Tabel *Disconnected*
Ketujuh tabel berikut (`fact_model_comparison`, `fact_threshold_curve`, `fact_confusion_matrix`, `fact_feature_importance`, `fact_fairness_audit`, `fact_veracity_summary`, `fact_pipeline_metrics`) sengaja **tidak direlasikan** ke dimensi operasional agar slicer Halaman 1–2 (`service_type`, `volume_bin`, `primary_state_code`, `score_origin`) **tidak mengubah atau mengaburkan** hasil evaluasi `val20`, audit keadilan M14, dan metrik Veracity/Storage Tahap 2–3.

---

## 4. Measures DAX Siap Tempel (Tabel Kosong `_Measures`)

Buat tabel kosong via **`Home → Enter data`** → beri nama `_Measures` → klik **Load**. Setelah menambahkan seluruh measure di bawah, klik kanan `Column1` → **Hide in report view** agar ikon `_Measures` berubah menjadi ikon kalkulator.

### A. KPI Operasional & Triage (Halaman 1 & Halaman 2)

> **Penting — Efek Filter `score_origin = "test_batch_unlabeled"` pada Halaman 2:**  
> `fact_provider_scores` memuat 3 jenis baris: `train_fit_reference` (`4,327` in-sample), `train_val_holdout` (`1,083` holdout), dan `test_batch_unlabeled` (`1,353` penyedia `Test`). Pada **Halaman 2**, memasang page-level filter `score_origin = "test_batch_unlabeled"` membuat measure yang membaca `fact_provider_scores` otomatis fokus hanya pada **1,353 penyedia `Test`**. Karena relasi `dim_provider → fact_provider_scores` bersifat *Single-direction*, measure yang menghitung `n_claims` atau `total_reimb` dari `dim_provider` **wajib** memakai `CROSSFILTER(..., Both)` secara lokal di dalam `CALCULATE` agar ikut terfilter oleh `score_origin` maupun `audit_priority_tier` tanpa mengubah relasi global!

```dax
Total Providers =
COUNTROWS(dim_provider)
-- Format: #,##0

Scored Test Providers =
CALCULATE(
    COUNTROWS(fact_provider_scores),
    fact_provider_scores[score_origin] = "test_batch_unlabeled"
)
-- Format: #,##0

High Priority Providers =
CALCULATE(
    COUNTROWS(fact_provider_scores),
    fact_provider_scores[audit_priority_tier] = "High"
)
-- Format: #,##0

Medium Priority Providers =
CALCULATE(
    COUNTROWS(fact_provider_scores),
    fact_provider_scores[audit_priority_tier] = "Medium"
)
-- Format: #,##0

Low Priority Providers =
CALCULATE(
    COUNTROWS(fact_provider_scores),
    fact_provider_scores[audit_priority_tier] = "Low"
)
-- Format: #,##0

% High Priority =
DIVIDE(
    [High Priority Providers],
    COUNTROWS(fact_provider_scores),
    0
)
-- Format: 0.00%

Total Claims =
SUM(fact_state_service_summary[n_claims])
-- Format: #,##0

Total Reimbursement (MU) =
SUM(fact_state_service_summary[total_reimb])
-- Format: #,##0

IP Reimbursement Share % =
DIVIDE(
    CALCULATE(SUM(fact_state_service_summary[total_reimb]), dim_claim_type[claim_type] = "IP"),
    [Total Reimbursement (MU)],
    0
)
-- Format: 0.00%

OP Reimbursement Share % =
DIVIDE(
    CALCULATE(SUM(fact_state_service_summary[total_reimb]), dim_claim_type[claim_type] = "OP"),
    [Total Reimbursement (MU)],
    0
)
-- Format: 0.00%

IP Claims Share % =
DIVIDE(
    CALCULATE(SUM(fact_state_service_summary[n_claims]), dim_claim_type[claim_type] = "IP"),
    [Total Claims],
    0
)
-- Format: 0.00%

Avg Priority Score =
AVERAGE(fact_provider_scores[audit_priority_score])
-- Format: 0.0000

Avg Ratio-Only Score =
AVERAGE(fact_provider_scores[ratio_only_score])
-- Format: 0.0000

Providers Shown (Queue) =
COUNTROWS(fact_provider_scores)
-- Format: #,##0

Claims Covered (Queue) =
CALCULATE(
    SUM(dim_provider[n_claims]),
    CROSSFILTER(dim_provider[Provider], fact_provider_scores[Provider], Both)
)
-- Format: #,##0

Reimb Covered (Queue MU) =
CALCULATE(
    SUM(dim_provider[total_reimb]),
    CROSSFILTER(dim_provider[Provider], fact_provider_scores[Provider], Both)
)
-- Format: #,##0

Claims in High-Priority Providers =
CALCULATE(
    SUM(dim_provider[n_claims]),
    CROSSFILTER(dim_provider[Provider], fact_provider_scores[Provider], Both),
    fact_provider_scores[audit_priority_tier] = "High"
)
-- Format: #,##0

Reimbursement in High-Priority Providers =
CALCULATE(
    SUM(dim_provider[total_reimb]),
    CROSSFILTER(dim_provider[Provider], fact_provider_scores[Provider], Both),
    fact_provider_scores[audit_priority_tier] = "High"
)
-- Format: #,##0

% Reimbursement in High-Priority =
DIVIDE(
    [Reimbursement in High-Priority Providers],
    [Reimb Covered (Queue MU)],
    0
)
-- Format: 0.00%

Val20 Flagged Reimb Share Note =
"Holdout val20 (PySpark_RF_Full, t_op=0.70): flagged providers cover 60.58% of val20 reimbursement (71.29% at t=0.50)."
-- Format: Text
```

### B. KPI Evaluasi Model & Pipeline (Halaman 3)

```dax
Best Model PR-AUC =
CALCULATE(
    MAX(fact_model_comparison[pr_auc]),
    fact_model_comparison[model_name] = "PySpark_RF_Full"
)
-- Format: 0.0000

Best Model ROC-AUC =
CALCULATE(
    MAX(fact_model_comparison[roc_auc]),
    fact_model_comparison[model_name] = "PySpark_RF_Full"
)
-- Format: 0.0000

Best Model F1 (t=0.70) =
CALCULATE(
    MAX(fact_confusion_matrix[f1]),
    fact_confusion_matrix[model_name] = "PySpark_RF_Full",
    fact_confusion_matrix[threshold_label] = "operational_f1"
)
-- Format: 0.0000

Best Model Precision (t=0.70) =
CALCULATE(
    MAX(fact_confusion_matrix[precision]),
    fact_confusion_matrix[model_name] = "PySpark_RF_Full",
    fact_confusion_matrix[threshold_label] = "operational_f1"
)
-- Format: 0.0000

Best Model Recall (t=0.70) =
CALCULATE(
    MAX(fact_confusion_matrix[recall]),
    fact_confusion_matrix[model_name] = "PySpark_RF_Full",
    fact_confusion_matrix[threshold_label] = "operational_f1"
)
-- Format: 0.0000

FP Reduction vs t=0.50 % =
VAR _fp050 =
    CALCULATE(
        SUM(fact_confusion_matrix[fp]),
        fact_confusion_matrix[model_name] = "PySpark_RF_Full",
        fact_confusion_matrix[threshold_label] = "fixed_0.50"
    )
VAR _fptop =
    CALCULATE(
        SUM(fact_confusion_matrix[fp]),
        fact_confusion_matrix[model_name] = "PySpark_RF_Full",
        fact_confusion_matrix[threshold_label] = "operational_f1"
    )
RETURN
    DIVIDE(_fp050 - _fptop, _fp050, 0)
-- Format: 0.00%

Raw CSV MiB =
CALCULATE(
    MAX(fact_pipeline_metrics[value]),
    fact_pipeline_metrics[metric_name] = "raw_csv_8_files"
)
-- Format: #,##0.00

Silver Parquet MiB =
CALCULATE(
    MAX(fact_pipeline_metrics[value]),
    fact_pipeline_metrics[metric_name] = "silver_parquet_snappy"
)
-- Format: #,##0.00

Gold CSV MiB =
CALCULATE(
    MAX(fact_pipeline_metrics[value]),
    fact_pipeline_metrics[metric_name] = "gold_powerbi_csv_11_files"
)
-- Format: #,##0.00

CSV to Parquet Savings % =
DIVIDE([Raw CSV MiB] - [Silver Parquet MiB], [Raw CSV MiB], 0)
-- Format: 0.00%
```

### C. Helper Teks & Disclaimer M14

```dax
Banner Disclaimer Text =
"Audit Priority Signal Only — Requires Human Auditor Review (Not Proven Fraud)"
-- Format: Text

Fairness Denom Note =
"Small-sample caution: volume_bin '>1000' in val20 has only n_providers=16 (n_actual_pos=12, n_actual_neg=4); 1 false positive = 25.00% FPR."
-- Format: Text

Currency Unit Note =
"Amounts shown in dataset monetary units (no currency code specified in source CSVs)."
-- Format: Text
```

### D. Conditional Formatting Helper (Opsional)

```dax
Tier Color Hex =
SWITCH(
    SELECTEDVALUE(fact_provider_scores[audit_priority_tier]),
    "High", "#D97706",
    "Medium", "#F59E0B",
    "Low", "#94A3B8",
    "#CBD5E1"
)
-- Format: Text (gunakan di Conditional Formatting -> Field value)
```

---

## 5. Desain Tata Letak 3 Halaman (16:9 `1280×720`, Data Storytelling M13)

### Page 1 — Executive Overview & Claims Landscape
**Tujuan:** Memberi gambaran cepat skala dataset, dominasi nilai klaim rawat inap, tren bulanan, distribusi prioritas `Test`, dan konsentrasi geografis.

```text
+------------------------------------------------------------------------------+
| HEADER (y=0..56): ClaimLens — Executive Overview & Claims Landscape          |
|                   [Banner Disclaimer Text] (amber lembut #FEF3C7, font 9pt)  |
+------------------------------------------------------------------------------+
| SLICER BAR (y=60..98): [dataset_split]  [claim_type]  [primary_state_code]   |
+------------+------------+------------+------------+--------------------------+
| KPI 1      | KPI 2      | KPI 3      | KPI 4      | KPI 5  (y=104..176)      |
|Total Claims|Total Reimb |Total Prov. |IP Share %  |High-Priority Test Prov.  |
|  693,603   |689,404,380 |   6,763    |   73.22%   |           121            |
+------------+------------+------------+------------+--------------------------+
| ZONE A (x=16..520, y=188..430)        | ZONE B (x=536..1264, y=188..430)     |
| Clustered Horizontal Bar:             | Line Chart: Tren Bulanan                |
| IP vs OP (% Claims vs % Reimb MU)     | X=fact_monthly_trends[claim_year_month] |
| Sorot: 7.21% IP klaim = 73.22% nilai! | Y = n_claims (atau total_reimb)         |
|                                       | Legend = dim_claim_type[claim_type]     |
+---------------------------------------+-----------------------------------------+
| ZONE C (x=16..520, y=442..680)        | ZONE D (x=536..1264, y=442..680)     |
| Horizontal Bar: Distribusi Tier Test  | Horizontal Bar: Top 10 State by MU   |
| Filter visual: score_origin =         | Y = dim_state[primary_state_code]    |
| "test_batch_unlabeled" (121/136/1096) | X = [Total Reimbursement (MU)]       |
| Color = [Tier Color Hex]              | Filter Top N = 10                    |
+---------------------------------------+--------------------------------------+
| FOOTER (y=688..716): [Currency Unit Note] | Source: CMS/Kaggle de-identified |
+------------------------------------------------------------------------------+
```

### Page 2 — Audit Priority Queue (Operational View)
**Tujuan:** Antrean kerja operasional auditor yang **terisolasi penuh** pada penyedia `Test` unlabeled.

> **WAJIB — Pasang Page-Level Filter di panel `Filters on this page`:**  
> Seret `fact_provider_scores[score_origin]` ke *Filters on this page* → pilih **`test_batch_unlabeled`** saja! Hal ini mencegah `4,327` baris in-sample (`train_fit_reference`) dan `1,083` baris `train_val_holdout` mencemari antrean operasional.

```text
+------------------------------------------------------------------------------+
| HEADER (y=0..56): ClaimLens — Audit Priority Queue (Unlabeled Test Batch)    |
|                   [Banner Disclaimer Text] — Filter: test_batch_unlabeled    |
+------------------------------------------------------------------------------+
| SLICER BAR (y=60..104):                                                      |
| [service_type]  [volume_bin]  [primary_state_code]  [audit_priority_tier]    |
+-------------+-------------+--------------+----------------+------------------+
| KPI 1       | KPI 2       | KPI 3        | KPI 4          | KPI 5 (110..176) |
|Prov. Shown  |High Priority|Claims Covered|Reimb Cov. (MU) |Avg Priority Score|
|   1,353     |     121     |   135,392    |  132,861,240   |     (dinamis)    |
+-------------+-------------+--------------+----------------+------------------+
| ZONE A (x=16..800, y=188..678)             | ZONE B (x=816..1264, y=188..678)|
| Table: Top-N Priority Review Queue         | Scatter Plot:                   |
| Sort: audit_priority_score DESC            | Volume vs Priority Score        |
| Cols: Provider, audit_priority_tier,       | X = dim_provider[n_claims]      |
|   audit_priority_score, ratio_only_score,  | Y = avg/max priority score      |
|   score_delta_full_minus_ratio,            | Legend = service_type           |
|   service_type, volume_bin, n_claims,      | Details = dim_provider[Provider]|
|   total_reimb, top_risk_reason             | Ref line Y = 0.70 (t_op)        |
| Formatting: bg #FEF3C7 utk High (lembut!)  | + Data bars lembut di score     |
+--------------------------------------------+---------------------------------+
| FOOTER (y=688..716): High-priority Test covers 60.51% Test MU | [Currency..] |
+------------------------------------------------------------------------------+
```

- **Interaksi lintas-visual:** Aktifkan *Filter* (bukan *Highlight*) dari Scatter Plot ke Tabel via `Format → Edit interactions`.
- **Opsional (lewati jika mepet deadline):** Buat halaman *Report Page Tooltip* mini (`320×200`) menampilkan `ip_claim_ratio`, `mean_los_ip`, `mean_reimb_per_claim`, dan `unique_bene_count` saat hover di Scatter Plot.

### Page 3 — Model Evaluation, Veracity & Fairness (M11 + M14)
**Tujuan:** Bukti transparansi model PySpark MLlib vs `scikit-learn`, dampak tuning threshold `t_op = 0.70`, audit bias M14, serta bukti kualitas data & kompresi Big Data. *(Seluruh visual menggunakan 7 tabel disconnected.)*

```text
+------------------------------------------------------------------------------+
| HEADER (y=0..52): ClaimLens — Model Evaluation, Veracity & M14 Fairness      |
|                   Model: PySpark_RF_Full | Val20 (n=1,083, 9.42% pos)        |
+------------------------------------------------------------------------------+
| KPI STRIP (y=58..116):                                                       |
| [PR-AUC: 0.6710] [ROC-AUC: 0.9406] [F1 t=0.70: 0.6439] [FP -53.75%] [73.84%] |
+---------------------------------------+--------------------------------------+
| ZONE A (x=16..632, y=126..308)        | ZONE B (x=648..1264, y=126..308)     |
| Table: 7-Model Comparison             | Line Chart: Threshold Trade-off      |
| fact_model_comparison (sorot          | X = fact_threshold_curve[threshold]  |
| PySpark_RF_Full; catat sklearn cepat  | Y = precision, recall, f1,           |
| di 4,327 baris agregat)               |     (pct_flagged / 100 atau axis 2)  |
+---------------------------------------+--------------------------------------+
| ZONE C (x=16..420, y=318..516)        | ZONE D (x=436..860, y=318..516)      |
| Matrix/Table: Confusion Matrix        | Horizontal Bar: Top 12 Feature Imp.  |
| fact_confusion_matrix (t=0.50 vs 0.70)| fact_feature_importance              |
| TP/FP/TN/FN: FP 80 -> 37 (-53.75%)    | Filter: model_name="PySpark_RF_Full" |
|                                       | Legend: feature_group (Ratio/Volume) |
+---------------------------------------+--------------------------------------+
| ZONE E (x=876..1264, y=318..516)                                             |
| Clustered Bar: Fairness FPR by Volume Bin (fact_fairness_audit)              |
| Filter: threshold_mode="operational_f1", group_type="volume_bin"             |
| X = group_value (sort), Y = fpr, Legend = model_variant (Full vs RatioOnly)  |
+------------------------------------------------------------------------------+
| ZONE F (x=16..632, y=526..680)        | ZONE G (x=648..1264, y=526..680)     |
| Table: Veracity Highlights            | Table/Bar: Storage & Pipeline Timing |
| fact_veracity_summary (1-10=1.11%,    | fact_pipeline_metrics (117.94 MiB -> |
| dup_event 81/162, Deduct=1068, Race!) | 30.85 MiB -> 3.04 MiB; overhead 3.05s)|
+---------------------------------------+--------------------------------------+
| FOOTER (y=688..716): [Fairness Denom Note] | RMSE excluded (classification)  |
+------------------------------------------------------------------------------+
```

> **Tip agar tidak sesak:** Jika Zone F & G terasa terlalu padat di layar `1280×720`, tampilkan **Bookmark toggle** (*Veracity* ↔ *Pipeline Timing*) atau pindahkan tabel panjang `fact_veracity_summary` ke *Page 4 — Appendix (Veracity Detail)* opsional sambil tetap menjaga 3 halaman inti rapi untuk PDF laporan.

---

## 6. Pemetaan Tantangan Visualisasi Big Data & Evaluasi Kritis (M13)

| Dimensi Big Data | Implementasi ClaimLens |
| --- | --- |
| **Volume** | PySpark mengagregasi **693,603 klaim mentah** (`117.94 MiB` CSV → `30.85 MiB` Silver Parquet, kompresi `3.82×` / hemat `73.84%`) menjadi **11 CSV Gold Layer sebesar `3.04 MiB`**, sehingga Power BI merender cepat tanpa menarik ratusan ribu baris transaksi mentah. |
| **Velocity** | Model operasi saat ini adalah ***batch refresh*** lokal (`Home → Refresh` setelah pipeline Python/Spark selesai; Stage 2 = `75.104 s`, Stage 3 = `62.215 s` total termasuk 6 PNG / `60.422 s` s.d. ekspor Gold), **bukan** *real-time streaming*. |
| **Variety** | Menyatukan 4 skema CSV berbeda (*provider labels*, *beneficiary*, *inpatient*, *outpatient*, termasuk kode DRG berawalan `'0'`, ICD alfanumerik `V`/`E`, dan perbedaan urutan kolom IP/OP) menjadi satu *Star Schema* bebas ambiguitas. |

**Evaluasi Kritis Pilihan Visual (*Clarity, Relevance, Minimal Clutter*):**
- **Horizontal Bar Chart** dipilih untuk `IP vs OP`, `Top 10 States`, `Tier Distribution`, dan `Top 12 Feature Importance` karena label kategori panjang terbaca mendatar dan perbandingan panjang bar jauh lebih presisi secara perseptual dibanding *pie/donut chart* multi-irisan.
- **Line Chart** dipakai untuk tren bulanan dan *threshold trade-off* karena sumbu X bersifat kontinu/terurut.
- **Scatter Plot** dipilih untuk Page 2 agar hubungan antara volume klaim (`n_claims`) dan skor prioritas terlihat instan tanpa menyembunyikan outlier.
- **Sorted Table** dipertahankan untuk *Audit Priority Queue* karena auditor operasional membutuhkan ID `Provider`, dua skor perbandingan (`Full` vs `RatioOnly`), dan alasan `top_risk_reason` secara presisi. Visual *3D chart* dan *gauge* berlebihan sengaja dihindari.

---

## 7. Checklist Verifikasi Angka & Skenario Demo Live OBS (Segmen 4, ~1:30)

### 7.1 Angka Kontrol Wajib Cocok Setelah `.pbix` Selesai Dirakit
- [ ] Total Providers (`dim_provider`): **`6,763`** (`train = 5,410`, `test = 1,353`)
- [ ] Total Claims (`fact_state_service_summary` / `fact_monthly_trends`): **`693,603`** (`IP = 50,025` / `7.21%`, `OP = 643,578` / `92.79%`)
- [ ] Total Reimbursement (MU): **`689,404,380`** (`IP = 504,812,800` / **`73.22%`**, `OP = 184,591,580` / **`26.78%`**)
- [ ] Top 3 States by MU (all splits): State **`5`** (`59,429,050`), State **`10`** (`55,349,850`), State **`33`** (`48,724,360`)
- [ ] Distribusi `Test` (`score_origin = "test_batch_unlabeled"`): **High = `121`**, **Medium = `136`**, **Low = `1,096`**
- [ ] Cakupan High-Priority `Test`: **`51,042` klaim** dan **`80,390,290` MU (`60.51%` dari total Test `132,861,240` MU)**
- [ ] Baris teratas `Test` di Page 2: **`PRV53866`** (`audit_priority_score = 0.9775`, `ratio_only_score = 0.9496`, `n_claims = 859`, `service_type = Both`, `volume_bin = 201-1000`, `primary_state_code = 23`, `total_reimb = 6,097,440`)
- [ ] Model terbaik Page 3 (`PySpark_RF_Full`): **`PR-AUC = 0.6710`**, **`ROC-AUC = 0.9406`**, `t_op = 0.70` → **`F1 = 0.6439`**, **`Precision = 0.6408`**, **`Recall = 0.6471`**, **FP `80 → 37` (`-53.75%`)**
- [ ] Storage: **`117.94 MiB` → `30.85 MiB` → `3.04 MiB`** (**`73.84%`** penghematan Raw → Silver)

### 7.2 Urutan Klik Demo Live OBS (75–90 detik)
1. **0:00–0:15 — Model View:** Tunjukkan Star Schema satu arah (`dim_dataset_split`, `dim_state`, `dim_claim_type`, `dim_provider`, `fact_provider_scores`, plus 7 tabel disconnected di sisi kanan).
2. **0:15–0:25 — Refresh Portability:** Tunjukkan tombol `Home → Refresh` (dan sebut parameter `pGoldPath` untuk reproduksibilitas).
3. **0:25–0:45 — Page 1 (Executive Overview):** Sorot KPI `693,603` klaim / `689.40M MU`, ketimpangan `IP 7.21% klaim = 73.22% nilai`, tren bulanan, dan distribusi `121 / 136 / 1,096`.
4. **0:45–1:10 — Page 2 (Audit Priority Queue):** Tunjukkan filter `test_batch_unlabeled` aktif, sorot `PRV53866`, lalu ubah slicer `service_type = OP_only` dan `volume_bin = 51-200` untuk memperlihatkan *cross-filtering* langsung pada tabel & Scatter Plot.
5. **1:10–1:30 — Page 3 (Model, Veracity & Fairness):** Sorot pemangkasan FP `80 → 37` di `t_op = 0.70`, perbandingan `PySpark_RF_Full` vs `PySpark_RF_RatioOnly` pada chart Fairness, catatan penyebut `>1000` (`n_neg = 4`), dan disclaimer *Requires Human Auditor Review*.

---

## 8. Daftar 5 Screenshot Wajib (`outputs/plots/`)

Setelah `.pbix` selesai dirakit dan diverifikasi angka kontrolnya, simpan 5 tangkapan layar resolusi tajam ke `outputs/plots/`:

1. `outputs/plots/pbi_power_query.png` — Power Query Editor memperlihatkan `pGoldPath`, daftar 11 query, dan tipe kolom `historic_audit_flag` / `primary_state_code`.
2. `outputs/plots/pbi_model_view.png` — *Model View* memperlihatkan relasi Star Schema satu arah + 7 tabel disconnected terpisah rapi.
3. `outputs/plots/pbi_page1_overview.png` — *Page 1: Executive Overview & Claims Landscape* (penuh `16:9`).
4. `outputs/plots/pbi_page2_queue.png` — *Page 2: Audit Priority Queue* (panel `Filters` menampilkan `score_origin = test_batch_unlabeled`).
5. `outputs/plots/pbi_page3_eval_fairness.png` — *Page 3: Model Evaluation, Veracity & M14 Fairness* (penuh `16:9`).

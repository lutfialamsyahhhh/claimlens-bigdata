# ClaimLens — Healthcare Claims Anomalies & Audit Prioritisation

Pipeline Big Data lokal (*Medallion Architecture*) dan dashboard Power BI Desktop untuk menghasilkan **sinyal prioritas audit** yang terukur, transparan, dan siap ditinjau auditor manusia dari **693,603 klaim layanan kesehatan historis** (IFB-451 Big Data 2026/2027, Institut Teknologi Nasional (ITENAS) Bandung — **CS8**).

![Python 3.11](https://img.shields.io/badge/Python-3.11-1B365D?style=flat-square&logo=python&logoColor=white)
![PySpark MLlib](https://img.shields.io/badge/PySpark_MLlib-3.5.10-0F766E?style=flat-square&logo=apachespark&logoColor=white)
![Power BI Desktop](https://img.shields.io/badge/Power_BI-Desktop-D97706?style=flat-square)
![License MIT](https://img.shields.io/badge/License-MIT-5B7C99?style=flat-square)
![Verification PASS](https://img.shields.io/badge/Verification-PASS-0F766E?style=flat-square)

> **Disclaimer Etika & Privasi (M14):**  
> **"Audit Priority Signal Only — Requires Human Auditor Review (Not Proven Fraud)"**.  
> Seluruh skor adalah alat bantu triase (*human-in-the-loop*), bukan penentuan hukum atau penolakan klaim otomatis. Atribut `Race` dikecualikan dari fitur ML (`EXCLUDE_FROM_ML_FEATURES`), `BeneID` mentah tidak dijadikan fitur/identifier laporan, dan seluruh nilai nominal dinyatakan dalam satuan generik **`MU` (monetary units)**.

---

## Ringkasan Eksekutif & Highlights

| Metrik Kunci | Hasil Aktual | Dampak Analitik |
| --- | --- | --- |
| **Volume Data Bronze → Silver** | `902,890` baris (`117.94 MiB` → `30.85 MiB`) | Kompresi Snappy Parquet **`3.82×`** (**hemat `73.84%`** disk) |
| **Gold Layer Power BI** | `11` CSV (**`3.04 MiB`** / `3,189,991` B) | Merangkum `693,603` klaim (`689,404,380 MU`; IP = **`73.22%` MU**) |
| **Model Utama (M11)** | **`PySpark_RF_Full`** (`32` fitur) | **`ROC-AUC = 0.9406`**, **`PR-AUC = 0.6710`** (`val20`, `n = 1,083`) |
| **Optimasi Threshold (`t_op`)** | `0.50` → **`0.70`** (`t_med = 0.35`) | `F1`: `0.6000 → 0.6439`, **False Positive `80 → 37` (`-53.75%`)** |
| **Cakupan Antrean `Test`** | `1,353` penyedia (`High = 121`, `Med = 136`, `Low = 1,096`) | Tier `High` mencakup `51,042` klaim & **`80,390,290 MU` (`60.51%` Test MU)** |

---

## Arsitektur Sistem & Model Data

### Arsitektur Pipeline End-to-End (Medallion)

![ClaimLens End-to-End Architecture](docs/diagrams/claimlens_architecture.png)

*Alur **Bronze → Silver → Provider Aggregation & Anti-Leak Split → Modeling & M14 Fairness → Gold Layer → Power BI Desktop → Human Auditor Review**, lengkap dengan pita tata kelola M14 dan verifikasi otomatis Tahap 5. Sumber dapat diedit di [claimlens_architecture.drawio](docs/diagrams/claimlens_architecture.drawio).*

### Star Schema Power BI (`relationships.tmdl`)

![ClaimLens Power BI Star Schema](docs/diagrams/claimlens_star_schema.png)

*Model semantik dengan **8 relasi Star Schema aktif** (3 *conformed dimensions* satu arah `→`, relasi `1:1 ↔ bothDirections` untuk `dim_provider ↔ fact_provider_scores`, 1 relasi otomatis `LocalDateTable_*`), **7 tabel *disconnected*** khusus Halaman 3 agar tidak terpengaruh slicer operasional, **`34` DAX measures** di `_Measures`, dan 4 kolom `sortByColumn` berbasis Power Query (bebas *circular dependency* DAX). Sumber dapat diedit di [claimlens_star_schema.drawio](docs/diagrams/claimlens_star_schema.drawio).*

---

## Showcase Dashboard Power BI Desktop

### Halaman 1 — Executive Overview & Claims Landscape
Menampilkan skala klaim & nilai penggantian (`693,603` klaim, `689,404,380 MU`), ketimpangan struktural rawat inap (`7.21%` klaim IP menyerap `73.22%` nilai MU), tren bulanan `2008-11` s.d. `2009-12`, distribusi tier `Test` (`121 / 136 / 1,096`), serta Top 10 kode wilayah dengan slicer `Dataset Split`, `Claim Type`, dan `Primary State Code`.

![Power BI Page 1 — Executive Overview](outputs/plots/pbi_page1_overview.png)

### Halaman 2 — Audit Priority Queue (Unlabeled Test Batch)
Antrean operasional yang diisolasi ketat melalui *page-level filter* `score_origin = "test_batch_unlabeled"` (`1,353` penyedia). Auditor dapat memfilter `Service Type`, `Volume Bin`, `Primary State Code`, dan `Priority Tier` untuk menelusuri peringkat skor (`PRV53866` teratas: `0.9775`, `859` klaim, `6,097,440 MU`), selisih skor `Full vs RatioOnly`, serta sebaran volume vs skor pada Scatter Plot.

![Power BI Page 2 — Audit Priority Queue](outputs/plots/pbi_page2_queue.png)

### Halaman 3 — Model Evaluation (M11), Veracity & Fairness Audit (M14)
Mengisolasi **7 tabel *disconnected*** untuk menampilkan perbandingan 7 model (`PySpark MLlib` vs `scikit-learn`), *confusion matrix* (`t=0.50` vs `t_op=0.70`), kurva *threshold trade-off* dual-axis, Top 12 *feature importance*, audit *FPR by Volume Bin*, ringkasan veracity, serta metrik kompresi & runtime pipeline.

![Power BI Page 3 — Model Evaluation, Veracity & Fairness](outputs/plots/pbi_page3_eval_fairness.png)

---

## Hasil Evaluasi Model & Analisis Threshold

### Perbandingan 7 Model (`val20` Unweighted, `n = 1,083`, `9.42%` Positif, Threshold `0.50`)

| Model | Framework | Set Fitur | Fitur | Accuracy | Precision | Recall | F1 | ROC-AUC | PR-AUC | Train (s) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `PySpark_LR_Full` | PySpark MLlib | Full | 32 | 0.8412 | 0.3529 | 0.8235 | 0.4941 | 0.9288 | 0.6359 | 7.3632 |
| `PySpark_DT_Full` | PySpark MLlib | Full | 32 | 0.8717 | 0.4115 | 0.8431 | 0.5531 | 0.8703 | 0.5922 | 2.6361 |
| **`PySpark_RF_Full`** | **PySpark MLlib** | **Full** | **32** | **0.9040** | **0.4937** | **0.7647** | **0.6000** | **0.9406** | **0.6710** | **3.5362** |
| `PySpark_LR_RatioOnly` | PySpark MLlib | RatioOnly | 25 | 0.8135 | 0.3148 | 0.8333 | 0.4570 | 0.9188 | 0.5125 | 3.0583 |
| `PySpark_RF_RatioOnly` | PySpark MLlib | RatioOnly | 25 | 0.8809 | 0.4254 | 0.7549 | 0.5442 | 0.9347 | 0.6527 | 3.8656 |
| `Sklearn_LR_Full` | scikit-learn | Full | 32 | 0.8587 | 0.3836 | 0.8235 | 0.5234 | 0.9350 | 0.6837 | 0.0430 |
| `Sklearn_RF_Full` | scikit-learn | Full | 32 | 0.8837 | 0.4348 | 0.7843 | 0.5594 | 0.9393 | 0.6787 | 0.7260 |

*Catatan jujur: pada `4,327` baris agregat `train80`, `scikit-learn` lebih cepat daripada PySpark karena bebas overhead JVM/Catalyst. `PySpark_RF_Full` dipilih sebagai model produksi lokal agar pipeline tetap terpadu mengolah `693,603` klaim mentah dan siap diperluas ke klaster terdistribusi.*

### Confusion Matrix & Trade-off Bisnis (`val20`, `n = 1,083`)

| Model | Mode Threshold | Threshold | TP | FP | TN | FN | Accuracy | Precision | Recall | F1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `PySpark_RF_Full` | `fixed_0.50` | `0.50` | 78 | 80 | 901 | 24 | 0.9040 | 0.4937 | 0.7647 | 0.6000 |
| **`PySpark_RF_Full`** | **`operational_f1`** | **`0.70`** | **66** | **37** | **944** | **36** | **0.9326** | **0.6408** | **0.6471** | **0.6439** |
| `PySpark_RF_RatioOnly` | `fixed_0.50` | `0.50` | 77 | 104 | 877 | 25 | 0.8809 | 0.4254 | 0.7549 | 0.5442 |
| `PySpark_RF_RatioOnly` | `operational_f1` | `0.65` | 68 | 46 | 935 | 34 | 0.9261 | 0.5965 | 0.6667 | 0.6296 |

Menaikkan ambang dari `0.50` ke `0.70` memangkas **false positive dari `80` menjadi `37` (`-53.75%`)**, meningkatkan *precision* dari `49.37%` ke `64.08%`, serta tetap menangkap **`60.58%`** total nilai penggantian pada `val20` (dengan penghematan beban investigasi manual auditor).

| Kurva ROC & Precision-Recall (`val20`) | Trade-off Threshold (`PySpark_RF_Full`) |
| :---: | :---: |
| ![ROC and PR Curves](outputs/plots/roc_pr_curves.png) | ![Threshold Trade-off](outputs/plots/threshold_tradeoff.png) |

### Ringkasan Veracity & Penyimpanan

| Pemeriksaan Veracity & Storage | Hasil Terverifikasi |
| --- | --- |
| Raw CSV (Bronze, `data/raw/`) | `8` file · `902,890` baris · `117.94 MiB` (`123,664,082` B) |
| Silver Parquet Snappy (`data/silver/`) | `3` dataset · `30.85 MiB` (`32,347,236` B, **`3.82×` / hemat `73.84%`**) |
| Gold CSV (`data/gold_powerbi/`) | `11` file · `3.04 MiB` (`3,189,991` B, UTF-8, desimal `.`) |
| Duplikat baris penuh / PK / orphan FK / kronologis | **`0`** di seluruh 8 tabel & kedua split |
| Overlap `Provider` Train vs Test | **`0`** (bebas *provider leakage*) |
| Overlap `BeneID` Train vs Test | `54,452` (`85.12%` dari `Test_Bene`; **`0`** beda atribut; `BeneID` mentah dikecualikan dari ML) |
| Pola duplikasi layanan non-ID (`is_dup_event_pattern`) | Train: `81` *extra rows* / `162` *flagged rows* · Test: `24` / `48` |
| Kolom khusus & kualitas | `DiagnosisGroupCode` (`StringType`, `3,166` leading-zero di `Train_IP`); `ClmProcedureCode_6` dibuang (`100%` null); `DeductibleAmtPaid` IP non-null konstan `1068.0 MU` |
| Runtime terbaru | Stage 2: **`75.104 s`** (overhead JVM `3.048 s`) · Stage 3: **`60.422 s`** s.d. Gold / **`62.215 s`** incl. 6 PNG |

---

## Etika, Privasi & Keterbatasan (M14)

- **Non-diskriminasi & privasi:** Atribut **`Race`** disimpan hanya di Silver Layer untuk audit kualitas/provenance (`EXCLUDE_FROM_ML_FEATURES`) dan **tidak ada** pada `dim_provider.csv` maupun `fact_feature_importance.csv`. **`BeneID`** mentah dikecualikan dari fitur ML untuk mencegah kebocoran identitas pasien.
- **Satuan netral (`MU`):** File CSV sumber tidak memuat kode mata uang sehingga seluruh nilai uang diberi label **`MU` (monetary units)**.
- **Pengawasan manusia:** Skor dan tier `High` / `Medium` / `Low` adalah **sinyal prioritas audit**, bukan bukti hukum pelanggaran; setiap keputusan wajib melalui tinjauan auditor manusia (*human-in-the-loop*).
- **Peringatan sampel kecil (`>1000`):** Pada holdout `val20`, `volume_bin = ">1000"` hanya memiliki `n_providers = 16` (`12` positif, `4` negatif), sehingga **1 false positive = `25.00%` FPR**.
- **Pemilihan metrik:** **`RMSE` tidak digunakan** karena tugas ini merupakan **klasifikasi biner**, bukan regresi. Evaluasi mengutamakan `PR-AUC`, `ROC-AUC`, `F1`, `Precision`, `Recall`, dan audit `FPR` per grup.
- **Arsitektur batch lokal:** Pembaruan dashboard bersifat *batch refresh* lokal (bukan *real-time streaming*).

---

## Struktur Repositori

```text
claimlens-bigdata/
├── .gitattributes
├── .gitignore
├── LICENSE
├── README.md
├── requirements.txt
├── data/
│   ├── raw/                  # 8 CSV sumber (immutable, gitignored)
│   ├── silver/               # 3 Parquet Snappy (gitignored)
│   └── gold_powerbi/         # 11 CSV Gold Layer (3.04 MiB)
├── src/
│   ├── config.py                     # Path dinamis & factory SparkSession
│   ├── 00_smoke_test_spark.py        # Tahap 1: smoke test Spark, CSV & Parquet
│   ├── 01_ingest_and_veracity.py     # Tahap 2: ingesti ketat & audit veracity
│   ├── 02_features_and_mllib.py      # Tahap 3: fitur, MLlib, sklearn, fairness, Gold, PNG
│   ├── run_pipeline.py               # Tahap 5: orkestrator CLI + log & manifest
│   └── verify_outputs.py             # Tahap 5: verifikasi otomatis read-only
├── notebooks/
│   └── 01_claimlens_demo.ipynb       # Notebook demo ringan (output bersih)
├── dashboard/
│   ├── ClaimLens_Dashboard.pbix      # Dashboard Power BI Desktop final (3 halaman)
│   ├── ClaimLens_Theme.json          # Tema kustom ramah buta warna
│   └── pbip/                         # Power BI Project (PBIR + TMDL)
├── docs/
│   ├── powerbi_build_guide.md        # Panduan Power Query, Star Schema, 34 DAX, wireframe
│   └── diagrams/
│       ├── claimlens_architecture.drawio
│       ├── claimlens_architecture.png
│       ├── claimlens_star_schema.drawio
│       └── claimlens_star_schema.png
└── outputs/
    ├── metrics/              # veracity_summary.json, veracity_missingness.csv, stage2/mllib JSON
    ├── models/               # Artefak PipelineModel tersimpan (gitignored)
    ├── plots/                # 6 diagnostik + 3 Spark UI + 5 screenshot Power BI
    ├── logs/                 # Log run_pipeline.py (gitignored)
    ├── run_manifest.json
    ├── verification_report.json
    └── verification_report.md
```

---

## Panduan Menyiapkan Data & Reproducibility (Windows 11)

### Prasyarat
- **Python `3.11.x`**, **Temurin JDK 17** (`JAVA_HOME`), **`HADOOP_HOME`** dengan `bin\winutils.exe` & `bin\hadoop.dll` (untuk PySpark lokal di Windows), dan **Microsoft Power BI Desktop**.

### Penempatan Dataset `data/raw/`
Delapan file CSV sumber (~`117.94 MiB`) **tidak di-commit** ke Git. Gunakan dataset publik *CMS / Kaggle de-identified Healthcare Provider Claims* lalu letakkan tepat dengan nama asli berikut di `data/raw/`:
1. `Train-1542865627584.csv`
2. `Test-1542969243754.csv`
3. `Train_Beneficiarydata-1542865627584.csv`
4. `Test_Beneficiarydata-1542969243754.csv`
5. `Train_Inpatientdata-1542865627584.csv`
6. `Test_Inpatientdata-1542969243754.csv`
7. `Train_Outpatientdata-1542865627584.csv`
8. `Test_Outpatientdata-1542969243754.csv`

### Perintah CLI

```powershell
# 1. Buat & aktifkan virtual environment Python 3.11
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# 2. Cek rencana eksekusi tanpa menjalankan Spark
.\.venv\Scripts\python.exe src\run_pipeline.py --dry-run

# 3. Verifikasi cepat read-only seluruh artefak Bronze/Silver/Gold/PBIP/Diagram/M14
.\.venv\Scripts\python.exe src\run_pipeline.py --verify-only

# 4. Menjalankan ulang pipeline PySpark penuh (Tahap 1 -> 2 -> 3 -> verify)
.\.venv\Scripts\python.exe src\run_pipeline.py --from-stage 1
```

*Catatan:* `run_pipeline.py` menjalankan skrip lokal `00 → 01 → 02 → verify_outputs.py` secara berurutan. Refresh GUI Power BI Desktop tidak dijalankan *headless*; buka `dashboard/ClaimLens_Dashboard.pbix` atau `dashboard/pbip/ClaimLens_Dashboard.pbip` di Power BI Desktop, ubah parameter Power Query **`pGoldPath`** ke lokasi folder `data\gold_powerbi` di komputer Anda, lalu klik **`Home → Refresh`**.

---

## Daftar Bukti & Artefak

- **Laporan verifikasi otomatis:** [outputs/verification_report.md](outputs/verification_report.md) & [outputs/verification_report.json](outputs/verification_report.json)
- **Panduan & diagram:** [docs/powerbi_build_guide.md](docs/powerbi_build_guide.md), [claimlens_architecture.drawio](docs/diagrams/claimlens_architecture.drawio), [claimlens_star_schema.drawio](docs/diagrams/claimlens_star_schema.drawio)
- **5 Screenshot Power BI wajib (`outputs/plots/`):** `pbi_power_query.png`, `pbi_page1_overview.png`, `pbi_page2_queue.png`, `pbi_page3_eval_fairness.png`, serta `pbi_model_view.png` *(tersedia di folder `outputs/plots/`, tidak disematkan di README ini karena rasio crop saat ini `1778×164 px` — disarankan *retake* tata letak 2–3 baris agar lebih proporsional)*
- **Bukti Spark UI (`outputs/plots/`):** `spark_ui_jobs.png`, `spark_ui_sql.png`, `spark_ui_executors.png`
- **6 Grafik diagnostik 200 DPI (`outputs/plots/`):** `roc_pr_curves.png`, `confusion_matrix_best_model.png`, `feature_importance_rf.png`, `fairness_fpr_by_volume_bin.png`, `threshold_tradeoff.png`, `volume_csv_vs_parquet.png`

---

## Sitasi, Lisensi & Penulis

```bibtex
@software{alamsyah2027claimlens,
  author       = {Alamsyah, Muhammad Lutfi},
  title        = {ClaimLens: Healthcare Claims Anomalies and Audit Prioritisation},
  year         = {2027},
  institution  = {Institut Teknologi Nasional (ITENAS) Bandung},
  note         = {IFB-451 Big Data (2026/2027), Case Study CS8}
}
```

- **Lisensi kode sumber:** [MIT License](LICENSE). Dataset asli *CMS / Kaggle de-identified Healthcare Provider Claims* tunduk pada ketentuan dan lisensi dari sumber masing-masing.
- **Penulis:** Muhammad Lutfi Alamsyah — Program Studi Informatika, Institut Teknologi Nasional (ITENAS) Bandung.

# ClaimLens

**IFB-451 Big Data (2026/2027) — ITENAS Bandung**  
**Option B:** New System  
**Studi Kasus:** CS8 — Healthcare Claims Anomalies and Audit Prioritisation  
**Modul Inti:** M11 (Spark MLlib) · M13 (Microsoft Power BI Desktop) · M14 (Ethics, Privacy & Future Trends) · Fondasi SC1–SC3 (PySpark/SQL/Parquet)

ClaimLens adalah sistem analitik Big Data lokal yang memproses klaim layanan kesehatan historis ter-deidentifikasi untuk menghasilkan **anomaly indicator** dan **audit priority signal** yang terukur, dapat ditelusuri, dan siap ditinjau oleh auditor manusia.

> **Disclaimer Etika & Privasi (M14):**  
> **"Audit Priority Signal Only — Requires Human Auditor Review (Not Proven Fraud)"**.  
> Sistem ini dirancang sebagai alat pendukung keputusan (*human-in-the-loop*), bukan penentuan hukum atau penolakan klaim otomatis. Atribut `Race` dipertahankan di Silver Layer hanya untuk audit kualitas (`EXCLUDE_FROM_ML_FEATURES`) dan `BeneID` mentah tidak dimasukkan ke fitur ML (mencegah kebocoran akibat **85.12%** overlap pasien Train–Test). Seluruh nilai nominal ditampilkan dalam satuan generik **`MU` (monetary units)** karena file CSV sumber tidak mencantumkan kode mata uang resmi.

---

## Struktur Folder Repositori

```text
claimlens-bigdata/
├── data/
│   ├── raw/                  # 8 file CSV sumber asli (immutable, read-only, gitignored)
│   ├── silver/               # 3 dataset Snappy Parquet (gitignored)
│   └── gold_powerbi/         # 11 CSV agregat/evaluasi untuk Power BI (3.04 MiB, dilacak Git)
├── src/
│   ├── config.py                     # Path dinamis, mapping kolom, factory SparkSession
│   ├── 00_smoke_test_spark.py        # Tahap 1: smoke test Spark, 8 CSV, Parquet Snappy
│   ├── 01_ingest_and_veracity.py     # Tahap 2: ingesti ketat, audit veracity, Silver Parquet
│   ├── 02_features_and_mllib.py      # Tahap 3: fitur Provider, MLlib, sklearn, fairness, Gold CSV, 6 PNG
│   ├── run_pipeline.py               # Tahap 5: orkestrator CLI end-to-end + log/manifest
│   └── verify_outputs.py             # Tahap 5: verifikasi otomatis read-only -> laporan JSON/MD
├── notebooks/
│   └── 01_claimlens_demo.ipynb       # Notebook demo ringan (kernel claimlens-py311)
├── dashboard/
│   ├── ClaimLens_Dashboard.pbix      # File Power BI Desktop final (3 halaman)
│   ├── ClaimLens_Theme.json          # Tema kustom ramah buta warna
│   └── pbip_test/                    # Power BI Project (PBIR + TMDL) untuk audit & version control
├── docs/
│   ├── powerbi_build_guide.md        # Panduan lengkap M, Star Schema, 34 DAX, wireframe 3 halaman
│   └── diagrams/
│       ├── claimlens_architecture.drawio   # Diagram arsitektur Medallion end-to-end
│       └── claimlens_star_schema.drawio    # Diagram Star Schema sesuai relationships.tmdl
└── outputs/
    ├── metrics/              # JSON/CSV metrik Tahap 2–3
    ├── models/               # Artefak PySpark PipelineModel (gitignored)
    ├── plots/                # 6 grafik diagnostik + 3 Spark UI + 5 screenshot Power BI
    ├── logs/                 # Log eksekusi run_pipeline.py (gitignored)
    ├── run_manifest.json     # Manifest eksekusi terakhir
    ├── verification_report.json
    └── verification_report.md
```

---

## Prasyarat Lingkungan (Terverifikasi)

- **OS:** Windows 11 (HP Victus 15, 12 logical cores, 15.23 GiB RAM)
- **Python (`.venv`):** `3.11.9` (`pyspark==3.5.10`, `numpy==1.26.4`, `pandas==2.3.3`, `pyarrow==19.0.1`, `scikit-learn==1.9.1`, `matplotlib==3.11.2`)
- **Java (`JAVA_HOME`):** Temurin OpenJDK `17.0.20.1+1`
- **Hadoop Native (`HADOOP_HOME`):** `C:\hadoop` (`winutils.exe` & `hadoop.dll`, kompatibel dengan `hadoop-client-*-3.3.4.jar`)
- **BI Tool:** Microsoft Power BI Desktop (dengan parameter portabel `pGoldPath`)

> *Catatan Path Berisi Spasi:* Seluruh path di `src/` diselesaikan dinamis lewat `Path(__file__).resolve().parent.parent` sehingga berjalan aman pada workspace `D:\My Coding\tubes\claimlens-bigdata`.

---

## Reproducibility: Menjalankan Pipeline & Verifikasi

Gunakan skrip orkestrasi [run_pipeline.py](src/run_pipeline.py) dan validator [verify_outputs.py](src/verify_outputs.py):

```powershell
# 1. Lihat rencana tahap tanpa mengeksekusi Spark
.\.venv\Scripts\python.exe src\run_pipeline.py --dry-run

# 2. Jalankan verifikasi otomatis read-only (cepat, tanpa JVM Spark)
.\.venv\Scripts\python.exe src\run_pipeline.py --verify-only

# 3. Alternatif panggil langsung verifikasi otomatis
.\.venv\Scripts\python.exe src\verify_outputs.py

# 4. Menjalankan ulang pipeline penuh (hanya bila diperlukan)
.\.venv\Scripts\python.exe src\run_pipeline.py --from-stage 1
```

*Catatan:* Refresh GUI Power BI Desktop (`.pbix`/`.pbip`) dan ekspor tangkapan layar manual tidak dijalankan secara *headless* oleh `run_pipeline.py`, tetapi keberadaan serta validitas artefaknya tetap diperiksa oleh `verify_outputs.py`.

---

## Ringkasan Angka Kontrol Utama

| Indikator | Nilai Terverifikasi |
| --- | --- |
| **Bronze (`data/raw/`)** | 8 CSV immutable · **902,890** baris · **117.94 MiB** |
| **Silver (`data/silver/`)** | 3 Parquet Snappy · **30.85 MiB** (**3.82×**, hemat **73.84%**) |
| **Gold (`data/gold_powerbi/`)** | 11 CSV · **3.04 MiB** (`3,189,991` bytes) |
| **Total Klaim & Nilai (Train+Test)** | **693,603** klaim · **689,404,380 MU** (**IP = 73.22% MU** dari 7.21% klaim) |
| **Model Utama (M11)** | **`PySpark_RF_Full`** (`ROC-AUC = 0.9406`, `PR-AUC = 0.6710`, `val20 n=1,083`) |
| **Threshold Operasional** | `t_op = 0.70` (`t_med = 0.35`) → `F1 = 0.6439`, **FP `80 → 37` (-53.75%)** |
| **Antrean `Test` (`n = 1,353`)** | **High = 121** (`51,042` klaim, `80,390,290 MU` / **60.51% Test MU**), **Medium = 136**, **Low = 1,096** |
| **Penyedia Skor Tertinggi `Test`** | `PRV53866` (`score = 0.9775`, `859` klaim, `6,097,440 MU`) |
| **Runtime Terbaru** | Stage 2: **`75.104 s`** (overhead `3.048 s`) · Stage 3: **`60.422 s`** s.d. Gold / **`62.215 s`** incl. 6 PNG |

---

## Artefak Visual & Diagram

- **5 Screenshot Power BI Desktop wajib (`outputs/plots/`):** `pbi_power_query.png`, `pbi_model_view.png`, `pbi_page1_overview.png`, `pbi_page2_queue.png`, `pbi_page3_eval_fairness.png`
- **Bukti Spark UI (`outputs/plots/`):** `spark_ui_jobs.png`, `spark_ui_sql.png`, `spark_ui_executors.png`
- **6 Grafik Diagnostik 200 DPI (`outputs/plots/`):** `roc_pr_curves.png`, `confusion_matrix_best_model.png`, `feature_importance_rf.png`, `fairness_fpr_by_volume_bin.png`, `threshold_tradeoff.png`, `volume_csv_vs_parquet.png`
- **2 Diagram Draw.io formal (`docs/diagrams/`):** `claimlens_architecture.drawio` dan `claimlens_star_schema.drawio`

---

## Keterbatasan & Tata Kelola (M14)

- Metrik **`RMSE`** tidak digunakan karena tugas ini merupakan **klasifikasi biner**, bukan regresi.
- **Peringatan sampel kecil:** `volume_bin` `>1000` pada holdout `val20` hanya memiliki `n_providers = 16` (`12` positif, `4` negatif), sehingga `1` false positive setara **`25.00%` FPR**.
- Arsitektur bersifat **batch refresh lokal** (bukan *real-time streaming*). Pada `4,327` baris agregat `train80`, `scikit-learn` lebih cepat daripada PySpark karena bebas overhead JVM/Catalyst; PySpark tetap dipertahankan untuk mengolah `693,603` klaim mentah dan skalabilitas horizontal.
- **Dataset:** Dataset publik klaim layanan kesehatan historis ter-deidentifikasi (Kaggle/CMS) — lengkapi sitasi resmi & lisensi pada laporan akhir.

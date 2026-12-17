# NYC 311 Pulse

> **End-to-End Big Data Storage, Cleaning, Domain Separation, Analytics & Machine Learning on New York City's 311 Service Requests (2025)**

*Living Document — This README introduces the dataset and problem statement, documents our HDFS storage, Task 2 cleaning/domain-separation Parquet pipeline, Hadoop MapReduce jobs and PySpark MLlib models, summarizes verified 2025 findings, and tracks project milestones.*

---

## Table of Contents
1. [About the Dataset](#1-about-the-dataset)
2. [Problem Definition](#2-problem-definition)
3. [System Architecture & Tech Stack](#3-system-architecture--tech-stack)
4. [Repository Structure](#4-repository-structure)
5. [Task 1 — HDFS Raw Storage](#5-task-1--hdfs-raw-storage-completed)
6. [Task 2 — Data Cleaning, Domain Separation & Parquet ETL](#6-task-2--data-cleaning-domain-separation--parquet-etl-completed)
7. [Task 4 — Hadoop MapReduce](#7-task-4--hadoop-mapreduce-completed)
8. [Task 5 — Machine Learning: Predicting Resolution Speed](#8-task-5--machine-learning-predicting-resolution-speed-completed)
9. [Task 6 — Streaming: Kafka + Spark Structured Streaming](#9-task-6--streaming-kafka--spark-structured-streaming-completed)
10. [Quickstart Guide](#10-quickstart-guide-reproduce-on-your-machine)
11. [Project Roadmap](#11-project-roadmap)

---

## 1. About the Dataset

New York City's **311** is the city's central 24/7 non-emergency hotline and digital portal connecting over 8 million residents, businesses, and visitors with municipal agencies. Every day, thousands of citizens report everyday urban issues—from illegal parking, residential noise, and heat/hot water outages to street defects, water leaks, park maintenance, and taxi complaints.

The full [NYC 311 Service Requests (2020–Present)](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9) portal dataset (`erm2-nwe9`) exceeds **23.4 million rows**. To enable full end-to-end distributed processing across all phases on local Hadoop/Spark setups, **NYC 311 Pulse** uses the complete **2025 calendar year snapshot**:

- **Volume:** **3,655,759** verified service requests (`2025-01-01` through `2025-12-31`), `0` duplicate keys.
- **Raw Schema:** **44 columns** (`2.37 GB` / `2,549,693,638` bytes uncompressed CSV).
- **Processed Schema:** **24 clean core columns** (partitioned by `year`/`month`, **252.63 MB** Snappy Parquet — **90.1% compression**) plus **6 dedicated domain-specific Parquet datasets** (**17.42 MB**) preserving all 10 sparse domain attributes with zero data loss.

*(For the complete 44-column data dictionary, missingness profile, and Parquet schemas, see [data/README.md](data/README.md). The data files are not included in this repository because of their size.)*

---

## 2. Problem Definition

### Real-World Problem & Significance
New York City's 311 system handles millions of non-emergency civic complaints every year across five boroughs and dozens of municipal agencies (including NYPD, HPD, DSNY, DOT, and DEP). In practice, city agencies and urban planners face a major operational challenge: **understanding where, when, and why service demand surges, how equitably and quickly agencies resolve requests across neighborhoods, and which recurring infrastructure or quality-of-life issues require proactive intervention rather than reactive ticketing.**

**Why This Problem Matters:**
- **Direct Impact on 8+ Million Residents:** Delays in resolving critical requests—such as `HEAT/HOT WATER` outages (315,948 requests in 2025), street/traffic hazards, or sanitation issues—directly affect public health, safety, and daily quality of life.
- **Resource Allocation & Agency Bottlenecks:** With NYPD alone absorbing 47.0% (1,717,594) and HPD 21.2% (774,590) of all 2025 requests, identifying complaint hotspots, peak hours, and SLA bottlenecks enables smarter staffing, dispatch prioritization, and budget allocation across boroughs.
- **Equity & Accountability:** Measuring resolution times and request volumes across boroughs (e.g., Brooklyn's 29.5% share vs. Staten Island's 3.7%) and ZIP codes helps uncover geographic disparities in municipal responsiveness.
- **Data-Driven Urban Governance:** Turning raw, messy civic logs into clean, structured, and domain-separated datasets lays the foundation for predictive surge forecasting, automated routing, and real-time operational monitoring.

### 2.1 The Core Challenges
1. **Large Scale:** Over 3.65 million annual rows (2.37 GB raw text) cannot be reliably explored or cleaned in spreadsheets or naive single-file workflows—requiring HDFS block storage and columnar Parquet layouts.
2. **Hidden & Structural Missingness:** Raw 311 records mix genuine nulls with placeholder text (`"Unspecified"`, `"N/A"`, `"0 Unspecified"`), contain impossible timestamps (`916` rows where `closed_date < created_date`), and include 10 highly sparse (>95% null) domain-specific columns (taxi pickups, highways, named parks, vehicles, DSNY garages, graffiti SLAs).
3. **Preserving Domain Value:** Blindly dropping sparse columns destroys rich specialized signals (e.g., TLC taxi pickup locations or DSNY graffiti SLA due dates). Separating related sparse attributes into dedicated domain datasets before pruning keeps the main table compact while preserving 100% of domain intelligence.

### 2.2 Key Questions We Aim to Answer
- **What are New Yorkers reporting most?** Which complaint types dominate citywide and within each borough?
- **Where are the hotspots?** Which boroughs, ZIP codes, precincts, and parks face the highest volume or longest delays?
- **How do requests shift over time?** What seasonal, monthly, weekly, and hourly demand patterns emerge?
- **How well do city agencies respond?** Which agencies handle the heaviest workloads, how fast are cases closed, and how well are SLAs met (e.g., DSNY graffiti `due_date`)?
- **What specialized trends appear in domain subsets?** How do taxi/for-hire complaints, highway incidents, and vehicle complaints behave compared to general residential tickets?
- **Can we predict slow cases early?** At the moment a complaint is filed, will it be resolved within 6 hours or take longer?

### 2.3 Relevance of the Five Vs of Big Data
The NYC 311 Service Requests dataset exhibits all **Five Vs of Big Data**, making distributed storage and processing (HDFS + Apache Spark) essential:

1. **Volume:** The full NYC 311 portal dataset (`erm2-nwe9`, 2020–Present) exceeds **23.4 million rows**. Even the single-year **2025 snapshot** contains **3,655,759 rows** across **44 columns** (**2.37 GB** uncompressed CSV, stored as 19 × 128 MB HDFS blocks), which exceeds comfortable single-machine spreadsheet/in-memory workflows and benefits from distributed Parquet storage (**252.63 MB** Snappy Parquet).
2. **Velocity:** NYC 311 operates **24/7** as a continuous civic stream, averaging **~10,000+ incoming requests per day** in 2025 across online portals (`42.8%`), phone (`26.5%`), and mobile (`23.4%`). Ingestion requires paginated API pulls (`fetch_nyc311_2025.py`) and motivates real-time stream processing (Task 6) to detect sudden complaint surges as they happen.
3. **Variety:** The dataset combines heterogeneous data types and domain contexts within a single 44-column schema: structured timestamps, geospatial coordinates (`latitude`/`longitude`, `bbl`, `council_district`, `police_precinct`), categorical agency/status fields, free-text descriptors, and **10 sparse domain-specific attributes** spanning taxis/TLC, bridges/highways, parks/playgrounds, vehicles, DSNY garages, and graffiti SLAs.
4. **Veracity:** Raw civic data is inherently noisy. Our audit uncovered **hidden missing values** disguised as `"Unspecified"`, `"N/A"`, `"NA"`, and `"0 Unspecified"`, **916 impossible timestamp records** (`closed_date < created_date`), inconsistent numeric/string types (e.g., `police_precinct` text, leading-zero identifiers like `incident_zip` and `bbl`), and >95% sparsity in specialized columns—requiring rigorous Spark validation before analysis.
5. **Value:** Once cleaned and partitioned into core and domain-specific Parquet tables with zero data loss, the dataset delivers high civic and analytical **value**: quantifying agency workloads, exposing neighborhood hotspots, tracking SLA compliance (e.g., DSNY graffiti `due_date`), and powering downstream MapReduce analytics, ML predictions, and streaming alerts.

---

## 3. System Architecture & Tech Stack

```text
[NYC Open Data API (erm2-nwe9 — Full Year 2025)]
                     │  src/etl/fetch_nyc311_2025.py
                     ▼
             [Local Raw Staging]   (data/raw/nyc311_2025.csv — 2.37 GB)
                     │  hdfs dfs -put  (infra/hdfs/bootstrap_hdfs.ps1)
                     ▼
              [HDFS Raw Zone]      (/nyc311/raw/nyc311_2025.csv — 19 × 128 MB blocks, HEALTHY)
                     │
                     ├──► [Task 2: Apache Spark Cleaning & Domain Split ETL]
                     │         (src/etl/clean_and_split_nyc311.py | config/spark_config.yaml)
                     │         ├──► [HDFS Main Parquet]    /nyc311/processed/nyc311_2025_cleaned/
                     │         │                           (year=2025/month=1..12 | 252.63 MB)
                     │         └──► [HDFS Domain Parquets] /nyc311/processed/domains/
                     │                                     ├── taxi_complaints/           (36,225 rows)
                     │                                     ├── bridge_highway_complaints/ (18,970 rows)
                     │                                     ├── park_facility_complaints/  (16,878 rows)
                     │                                     ├── vehicle_complaints/       (157,996 rows)
                     │                                     ├── dsny_derelict_vehicles/    (11,783 rows)
                     │                                     └── dsny_graffiti_sla/         (16,614 rows)
                     │
                     ├──► [Task 3: Exploratory Data Analysis & Visualizations]  (notebooks/)
                     ├──► [Task 4: Hadoop MapReduce Batch Jobs]                 (src/mapreduce/)
                     ├──► [Task 5: Spark MLlib Classification & Regression]     (notebooks/Machin Learning/)
                     └──► [Task 6: Kafka + Spark Structured Streaming (12h)]    (src/streaming/)
                               ├──► [HDFS Streaming Cleaned] /nyc311/streaming/raw_cleaned/
                               ├──► [HDFS Aggregations]      /nyc311/streaming/aggregations/
                               └──► [HDFS Checkpoint]        /nyc311/streaming/checkpoints/nyc311_consumer/
```

| Layer | Technology / Location | Purpose |
| :--- | :--- | :--- |
| **Data Ingestion** | NYC Open Data SODA API ([src/etl/fetch_nyc311_2025.py](src/etl/fetch_nyc311_2025.py)) | Daily paginated pull of 2025 requests with safe `location` string normalization |
| **Distributed Storage** | Apache Hadoop HDFS 3.3.6 ([infra/hdfs/](infra/hdfs/), [docs/hdfs_storage.md](docs/hdfs_storage.md)) | Block-distributed storage for raw CSV (`/nyc311/raw/`), Snappy Parquet (`/nyc311/processed/`), and streaming outputs/checkpoints (`/nyc311/streaming/`) |
| **Cleaning & Parquet ETL** | Apache Spark ([src/etl/clean_and_split_nyc311.py](src/etl/clean_and_split_nyc311.py)) | Hidden-missing normalization, domain separation, type enforcement, coordinate & date validation |
| **Batch Processing** | Hadoop Streaming + PySpark ([src/mapreduce/](src/mapreduce/), [src/spark/](src/spark/)) | Distributed complaint counts & cross-engine performance benchmarks |
| **Machine Learning** | PySpark MLlib ([notebooks/Machin Learning/](notebooks/Machin%20Learning/)) | Fast vs. slow resolution classification & resolution-time regression |
| **Real-Time Streaming** | Apache Kafka 3.9.2 + Spark Structured Streaming ([src/streaming/](src/streaming/), [infra/streaming/](infra/streaming/)) | Live API & Parquet replay producers, 12-hour fault-tolerant consumer with HDFS checkpointing & live cleaning/aggregations |
| **Configuration** | YAML ([config/spark_config.yaml](config/spark_config.yaml)) | Centralized Spark memory, driver host, Parquet compression, HDFS URIs, cleaning bounds, and Kafka streaming settings |
| **Notebooks & Docs** | Jupyter ([notebooks/](notebooks/)), Markdown ([docs/](docs/), [logs/](logs/)) | Reproducible walkthroughs, audit logs, and technical reports |

---

## 4. Repository Structure

```text
nyc311-pulse/
├── config/
│   └── spark_config.yaml                        # Spark, HDFS, Parquet, and cleaning parameters
├── data/
│   ├── README.md                                # Full 44-column dictionary, domain schemas & read guides
│   ├── raw/                                     # (Git-ignored) Local raw CSV staging
│   └── processed/                               # (Git-ignored) Local Snappy Parquet mirror
├── docs/
│   ├── hdfs_storage.md                          # Task 1 HDFS architecture, fsck & setup guide
│   ├── hdfs_screenshots.pdf                     # Task 1 NameNode UI & terminal verification
│   ├── data_cleaning_and_domains.md             # Task 2 cleaning audit, domain split & Parquet report
│   ├── mapreduce_report_section.md              # Task 4 Hadoop MapReduce report
│   └── phase3_pyspark_and_performance.md        # Task 4 PySpark & cross-engine benchmark report
├── infra/
│   ├── hdfs/
│   │   └── bootstrap_hdfs.ps1                   # PowerShell helper to create & populate HDFS folders
│   └── streaming/
│       └── schedule_consumer_12h.ps1            # Windows Task Scheduler helper (12-hour Spark consumer)
├── logs/
│   ├── hdfs_fsck.txt                            # Task 1 HDFS fsck verification log
│   └── cleaning_pipeline_report.txt             # Task 2 cleaning audit & summary statistics log
├── notebooks/
│   └── 02_data_cleaning_and_parquet_etl.ipynb   # Interactive Task 2 PySpark cleaning & Parquet notebook
├── src/
│   ├── etl/
│   │   ├── fetch_nyc311_2025.py                 # NYC Open Data 2025 API downloader
│   │   └── clean_and_split_nyc311.py            # Production PySpark cleaning, domain split & Parquet ETL
│   ├── mapreduce/                               # Task 4 Hadoop MapReduce jobs
│   │   ├── mapper.py
│   │   ├── reducer.py                           # Also used as the combiner
│   │   ├── parquet_to_csv.py
│   │   └── results/                             # Results and execution logs
│   ├── spark/                                   # Task 4 PySpark analytics & benchmark suite
│   │   ├── complaint_count_spark.py             # PySpark DataFrame, Spark SQL & RDD analytics
│   │   ├── benchmark_phase3.py                  # Multi-scale benchmark & correctness verifier
│   │   ├── plot_phase3_comparison.py            # Task 4 performance & scalability chart generator
│   │   └── results/                             # TSV outputs, summaries & benchmark CSV/JSON
│   └── streaming/
│       ├── kafka_server.properties              # Kafka broker configuration (localhost:9092)
│       ├── live_producer.py                     # Live NYC Open Data API -> Kafka producer (keyset + SQLite dedup)
│       ├── producer.py                          # Cleaned Parquet replay -> Kafka producer (resumable checkpoint)
│       ├── spark_consumer.py                    # 12-hour Spark Structured Streaming consumer + checkpoint -> HDFS Parquet
│       └── STREAMING.md                         # Task 6 Kafka + Spark Streaming setup & runbook
├── reports/
│   └── phase3_performance_comparison.png        # Task 4 engine & scalability comparison chart
├── .gitignore                                   # Excludes raw/processed CSV & Parquet files
├── requirements.txt                             # Python & PySpark dependencies
└── README.md                                    # Project overview, results & roadmap
```

---

## 5. Task 1 — HDFS Raw Storage (Completed)

- **Dataset:** NYC 311 Service Requests, Year 2025 (`3,655,759` rows, `44` columns, `2.37 GB` CSV)
- **HDFS Path:** `/nyc311/raw/nyc311_2025.csv` (`19` blocks × 128 MB, replication `1`, `HEALTHY`, `0` missing/corrupt blocks)
- **Spark URI:** `hdfs://localhost:9000/nyc311/raw/nyc311_2025.csv`
- **NameNode Web UI:** `http://localhost:9870`
- **Full Documentation:** [docs/hdfs_storage.md](docs/hdfs_storage.md) & [docs/hdfs_screenshots.pdf](docs/hdfs_screenshots.pdf)

---

## 6. Task 2 — Data Cleaning, Domain Separation & Parquet ETL (Completed)

Full technical report: [docs/data_cleaning_and_domains.md](docs/data_cleaning_and_domains.md) | Execution log: [logs/cleaning_pipeline_report.txt](logs/cleaning_pipeline_report.txt)

### Key Cleaning Actions
1. **Hidden Missing Normalization:** Trimmed all strings and converted `""`, `"Unspecified"`, `"N/A"`, `"NA"`, and `"0 Unspecified"` (case-insensitive) to true `NULL`.
2. **Domain Separation Before Column Pruning:** Extracted **6 clean domain-specific Parquet datasets** capturing all 10 high-null (>95% missing) specialized columns before dropping them from the main table.
3. **Schema & Validity Enforcement:**
   - Parsed `created_date`, `closed_date`, `resolution_action_updated_date`, and `due_date` into `TIMESTAMP`.
   - Fixed **`916` impossible date records** (`closed_date < created_date` -> `closed_date = NULL`).
   - Validated `latitude` ∈ `[40.4, 41.0]` and `longitude` ∈ `[-74.3, -73.6]` as `DOUBLE`.
   - Cast `council_district` to `INT` and extracted numeric `police_precinct` via regex `(\d+)` to `INT`.
   - Kept `unique_key`, `incident_zip`, and `bbl` as `STRING` to preserve leading zeros.
   - Verified `borough == park_borough` on **100% of rows** (`3,655,759 / 3,655,759`) and removed redundant/secondary columns.
   - Retained legitimate nulls in `status`, `complaint_type`, location, and descriptive columns (**0 rows deleted**).
4. **Columnar Parquet Storage:** Exported Snappy-compressed Parquet to HDFS `/nyc311/processed/`, shrinking the main dataset from **2,549.7 MB CSV -> 252.63 MB Parquet (90.1% reduction)**.

### Verified Processed Datasets in HDFS (`/nyc311/processed/`)

| HDFS Path | Rows | Columns | Size | Purpose |
| :--- | ---: | ---: | ---: | :--- |
| `/nyc311/processed/nyc311_2025_cleaned/` | **3,655,759** | 24 + `year`/`month` | 252.63 MB | Main citywide cleaned dataset (12 monthly partitions) |
| `/nyc311/processed/domains/vehicle_complaints/` | **157,996** | 27 | 11.08 MB | Preserves `vehicle_type` (NYPD abandoned/parking/noise vehicles) |
| `/nyc311/processed/domains/taxi_complaints/` | **36,225** | 29 | 2.66 MB | Preserves `taxi_company_borough`, `taxi_pick_up_location`, `vehicle_type` (100% TLC) |
| `/nyc311/processed/domains/bridge_highway_complaints/` | **18,970** | 30 | 0.82 MB | Preserves `bridge_highway_name`, `direction`, `segment`, `road_ramp` |
| `/nyc311/processed/domains/park_facility_complaints/` | **16,878** | 27 | 1.11 MB | Preserves named `park_facility_name` (parks, playgrounds, schools) |
| `/nyc311/processed/domains/dsny_graffiti_sla/` | **16,614** | 27 | 1.03 MB | Preserves `due_date` (`TIMESTAMP`) for DSNY graffiti SLA analysis |
| `/nyc311/processed/domains/dsny_derelict_vehicles/` | **11,783** | 27 | 0.72 MB | Preserves `facility_type` (`DSNY Garage` derelict vehicle tickets) |

All `unique_key` values in the domain datasets exist in the main dataset, so they are subsets rather than new data.

### 2025 Dataset Highlights (From Cleaned Parquet)
- **Top Boroughs:** Brooklyn (`1,078,420` — 29.5%), Queens (`878,290` — 24.0%), Bronx (`836,872` — 22.9%), Manhattan (`725,221` — 19.8%), Staten Island (`134,348` — 3.7%).
- **Top Agencies:** NYPD (`1,717,594` — 47.0%), HPD (`774,590` — 21.2%), DSNY (`326,780` — 8.9%), DOT (`212,103` — 5.8%), DEP (`197,805` — 5.4%).
- **Top Complaint Types:** Illegal Parking (`577,257`), Noise - Residential (`463,349`), HEAT/HOT WATER (`315,948`), Noise - Street/Sidewalk (`173,049`), Blocked Driveway (`172,723`).
- **Resolution & Channels:** `98.58%` of 2025 requests are `Closed`; `42.8%` were submitted `ONLINE`, `26.5%` by `PHONE`, and `23.4%` via `MOBILE`.

---

## 7. Task 4 — Distributed Processing & Performance Comparison: Hadoop MapReduce & PySpark (Completed)

**Task:** count 311 service requests per `complaint_type` over all of 2025 (3,655,759 records). The exact same task is implemented with **Hadoop Streaming + Python** (reading from and writing to HDFS) and **PySpark** (DataFrame API, Spark SQL, and RDD API), and benchmarked against **Pandas** across multiple input sizes.

### 7.1 Hadoop MapReduce

#### What was done

- **Input:** the cleaned Parquet data from Task 2 was exported to CSV (7 columns, no header) with `src/mapreduce/parquet_to_csv.py`, because Hadoop Streaming reads text. The 12 monthly files (~302 MB) are stored in HDFS at `/nyc311/clean_csv/`.
- **Mapper** (`src/mapreduce/mapper.py`): emits `complaint_type<TAB>1` per record; rows with an empty complaint type are skipped (42 of 3,655,759).
- **Reducer** (`src/mapreduce/reducer.py`): sums the counts per complaint type. The same script is used as the **combiner**.
- **Execution:** Hadoop 3.2.4, Hadoop Streaming jar, input and output on HDFS under `/nyc311/output/`. Jobs ran in Hadoop **local mode** (YARN was not configured), so HDFS storage is real but tasks ran on a single machine.

#### Results

- 197 distinct complaint types; the counts sum to 3,655,717 records.
- Top types: Illegal Parking (577,257), Noise - Residential (463,349), HEAT/HOT WATER (315,948), Noise - Street/Sidewalk (173,049), Blocked Driveway (172,723).
- Output with and without the combiner is identical.

| Metric (12 months) | Without combiner | With combiner |
|---|---|---|
| Reduce input records | 3,655,717 | 2,063 |
| Shuffled bytes | 76,747,439 | 49,113 |
| Execution time | 21.6 s | 22.7 s |

| Months | Records | Time (with combiner) |
|---|---|---|
| 1 | 336,697 | 4 s |
| 3 | 973,803 | 8 s |
| 6 | 1,858,748 | 13 s |
| 12 | 3,655,759 | 22.7 s |

The combiner cut shuffled data by about 99.9% but did not reduce runtime, since local mode has no network transfer to save. Time grows roughly linearly with input size.

### 7.2 PySpark & Cross-Engine Performance Comparison

Full technical report: [docs/phase3_pyspark_and_performance.md](docs/phase3_pyspark_and_performance.md)

![Engine and Scalability Performance Comparison](reports/phase3_performance_comparison.png)

#### What Was Done
- **PySpark Distributed Implementations (`src/spark/complaint_count_spark.py`):**
  - Implemented the exact same `complaint_type` count task using **PySpark DataFrame API**, **Spark SQL**, and **PySpark RDD API** (`map` + `reduceByKey`).
  - Added distributed DataFrame & Spark SQL aggregations computing borough-level resolution times (`avg` and `median` hours) and top 10 agency closure rates (`src/spark/results/borough_summary.csv`, `top_agencies_summary.csv`).
- **Cross-Engine Benchmark & Correctness (`src/spark/benchmark_phase3.py`):**
  - Verified **100% exact key-for-key correctness** across **Pandas**, **Hadoop MapReduce**, **PySpark RDD**, **PySpark DataFrame**, and **Spark SQL** (`197` distinct complaint types, `3,655,717` counted records).
  - Benchmarked all engines on **equivalent 7-column CSVs** and **columnar Snappy Parquet** across **1, 3, 6, and 12 months** (`336,697` to `3,655,759` rows) without sampling.

#### Full-Year 2025 Performance Summary (3,655,759 Rows)

| Engine | Input Format | Median Time (s) | Speedup vs MapReduce |
| :--- | :--- | ---: | ---: |
| **Spark SQL** | Parquet | **0.449** | **50.6×** |
| **PySpark DataFrame** | Parquet | **0.482** | **47.1×** |
| **Pandas** | Parquet | **0.500** | **45.4×** |
| **Pandas** | CSV | **1.345** | **16.9×** |
| **Spark SQL** | CSV | **1.663** | **13.7×** |
| **PySpark DataFrame** | CSV | **1.831** | **12.4×** |
| **Hadoop MapReduce** | CSV | **22.700** | 1.0× (baseline) |
| **PySpark RDD** | CSV | **23.423** | 0.97× |
| **PySpark RDD** | Parquet | **24.448** | 0.93× |

- **Key Takeaways:** DataFrame/Spark SQL execute in the JVM via Catalyst/Tungsten (~50× faster than PySpark RDD on Parquet, which pays Python-JVM serialization overhead). Columnar Parquet provides ~2.7×–3.8× speedup over CSV. While Pandas leads on 1-month data (`0.051s`), Spark SQL (`0.449s`) and PySpark DataFrame (`0.482s`) stay nearly flat and surpass Pandas at 3.66M rows.

#### Run PySpark & Benchmarks
```powershell
python src\spark\complaint_count_spark.py --mode local
python src\spark\benchmark_phase3.py
python src\spark\plot_phase3_comparison.py
```

---

## 8. Task 5 — Machine Learning: Predicting Resolution Speed (Completed)

We build and compare **PySpark MLlib** classification models that predict, at the moment a complaint is filed, whether it will be resolved **fast (within 6 hours)** or **slow (more than 6 hours)**. Knowing early which complaints are likely to be slow lets agencies prioritise, allocate staff, and set realistic expectations for citizens.

- **Input:** information available when a complaint is created (agency, complaint type, descriptor, location type, borough, community board, channel, coordinates, hour, day of week).
- **Output:** `1` (slow, more than 6 hours) or `0` (fast, 6 hours or less).
- **Data:** the main cleaned Parquet dataset from Task 2.
- As a complementary task, we also predict the resolution time itself with a regression model (Section 8.6).

### 8.1 Pipeline Overview

```text
Parquet (3.66M rows)
   -> resolution time + label (6 h threshold)
   -> time-based split (train: months 1-10, test: months 11-12)
   -> feature engineering (time features, missing values, top-30 categories)
   -> Spark ML Pipeline (StringIndexer -> OneHotEncoder -> Imputer -> VectorAssembler)
   -> classification models (Logistic Regression, Random Forest, GBT)
   -> regression model (Linear Regression vs constant-median baseline)
   -> evaluation (Accuracy, Precision, Recall, F1, AUC, confusion matrix | RMSE, MAE, R2)
```

### 8.2 Label Definition

- `resolution_hours = (closed_date - created_date) / 3600`
- 55,148 records (1.5%) without `closed_date` were removed because they have no label (3,600,611 records remain).
- **Time-based split first, threshold second**, to avoid leakage: the threshold was chosen from the **training set only**.

| Candidate threshold (h) | % slow in train |
|---|---|
| 2 | 63.9% |
| 4 | 54.5% |
| **6** | **50.2%** |
| 12 | 44.2% |
| 24 | 36.9% |
| 48 | 29.1% |

**Chosen threshold: 6 hours** (almost perfectly balanced classes and an easy-to-explain meaning).

| Set | Months | Rows | Fast (0) | Slow (1) | % slow |
|---|---|---|---|---|---|
| Train | 1-10 | 2,972,124 | 1,481,430 | 1,490,694 | 50.2% |
| Test | 11-12 | 628,487 | 285,422 | 343,065 | 54.6% |

The majority-class baseline accuracy on the test set is therefore **54.6%**.

### 8.3 Feature Engineering and Preprocessing

- **Time features** from `created_date`: `created_hour`, `created_dayofweek`, `is_weekend`.
- **Missing categorical values** replaced with `"Unknown"`; missing latitude/longitude imputed with the training-set median.
- **High-cardinality reduction:** `complaint_type`, `descriptor` (941 distinct values) and `location_type` keep their 30 most frequent categories (computed on train only); the rest become `"Other"`.
- **Categorical features (7):** agency, complaint_type, descriptor, borough, open_data_channel_type, location_type, community_board.
- **Numeric features (5):** latitude, longitude, created_hour, created_dayofweek, is_weekend.
- **Spark ML Pipeline** fitted on the training set only: `StringIndexer` -> `OneHotEncoder` -> `Imputer` -> `VectorAssembler`, giving a **207-dimensional** feature vector per complaint.

**Leakage prevention**
- Excluded because they are only known after resolution: `closed_date`, `status`, `resolution_description`, `resolution_action_updated_date`, `resolution_hours`.
- `month` is excluded because train and test months do not overlap.
- Threshold, top-30 categories, indexers and imputer values are all learned from the training set only.

### 8.4 Models and Results

Positive class = slow (1). All metrics below are on the **test set** (Nov-Dec 2025).

| Model | Accuracy | Precision | Recall | F1 | AUC | Training time (s) |
|---|---|---|---|---|---|---|
| Logistic Regression (maxIter=20) | 0.9068 | **0.9340** | 0.8923 | 0.9127 | 0.9489 | **29.7** |
| Random Forest (numTrees=30, maxDepth=10) | 0.9064 | 0.9199 | **0.9076** | 0.9137 | 0.9370 | 332.2 |
| GBT (maxIter=20, maxDepth=5, stepSize=0.1) | **0.9084** | 0.9323 | 0.8973 | **0.9145** | **0.9491** | 442.8 |

Train-set metrics (to check overfitting):

Train-set metrics (to check overfitting):

| Model | Accuracy | F1 | AUC |
|---|---|---|---|
| Logistic Regression | 0.8899 | 0.8864 | 0.9508 |
| Random Forest | 0.8840 | 0.8838 | 0.9343 |
| GBT | 0.8932 | 0.8901 | 0.9514 |

**Confusion matrices (test set, rows = actual, columns = predicted)**

| Logistic Regression | pred fast | pred slow |
|---|---|---|
| actual fast | 263,800 | 21,622 |
| actual slow | 36,940 | 306,125 |

| Random Forest | pred fast | pred slow |
|---|---|---|
| actual fast | 258,302 | 27,120 |
| actual slow | 31,714 | 311,351 |

| GBT | pred fast | pred slow |
|---|---|---|
| actual fast | 263,075 | 22,347 |
| actual slow | 35,244 | 307,821 |

**Key observations**
- All three models reach about 90.6-90.8% test accuracy, roughly 36 points above the 54.6% baseline.
- GBT has the best Accuracy, F1 and AUC, but its margin over Logistic Regression is tiny (+0.0016 accuracy, +0.0018 F1, +0.0002 AUC).
- Random Forest has the best Recall (31,714 false negatives, the fewest) but the lowest Precision and AUC.
- Logistic Regression has the best Precision and almost the same overall performance, while training about 11x faster than Random Forest and 15x faster than GBT.
- Train and test metrics are close for all models, so there is no sign of overfitting.
- Because the models are so close, the choice is mainly a trade-off between predictive performance and training cost: Random Forest if catching slow complaints matters most, Logistic Regression if speed and simplicity matter.

### 8.5 Feature Importance

Random Forest importance, grouped by original column:

| Column | Importance |
|---|---|
| agency | 0.387 |
| location_type | 0.283 |
| complaint_type | 0.166 |
| descriptor | 0.124 |
| open_data_channel_type | 0.025 |
| community_board | 0.008 |
| other columns (borough, coordinates, hour, day, weekend) | < 0.003 each |

Four columns account for about 96% of the total importance. The top single features are `agency = NYPD` (0.261), `location_type = Street/Sidewalk` (0.143) and `agency = HPD` (0.098). Importance reflects contribution to the model's splits, not causality.

### 8.6 Regression: Predicting Resolution Time

We also predict the actual resolution time with Linear Regression, compared with a constant-median baseline.

- Target: `log1p(resolution_hours)` (the distribution is highly right-skewed: median about 6 h, 99th percentile about 5,394 h).
- Training targets are capped at the training-set 99th percentile; the test set is not capped.
- Same features, training period (months 1-10) and test period (months 11-12) as the classification task.

| Model | RMSE (log) | MAE (log) | R² | MAE (hours) | Median error (hours) | Training time (s) |
|---|---|---|---|---|---|---|
| Baseline (constant median) | 2.3341 | 1.8582 | -0.1446 | 214.28 | 6.04 | - |
| Linear Regression | 1.1169 | 0.8050 | 0.7379 | 175.74 | 6.21 | 9.3 |

- On the log scale, RMSE drops by about 52% and MAE by about 57% versus the baseline; R² = 0.738.
- A log-MAE of 0.805 means a typical prediction is off by a factor of about 2.2 (about 6.4 for the baseline): the model captures the order of magnitude of resolution time.
- In real hours the benefit is weaker: the mean error drops by about 18%, but the median error (6.21 h) is not better than the baseline (6.04 h).
- The regression complements the classification task but does not replace it; fast/slow classification is the more reliable formulation.

---
### 8.7 Insights and Recommendations

**Insights**

1. Agency is the strongest predictor of resolution speed: about 12% of NYPD complaints are slow in the training months, versus about 98% of HPD complaints.
2. Agency, location type, complaint type and descriptor carry about 96% of the importance; time of day, day of week and coordinates add very little.
3. A simple linear model matches the ensemble models (F1 0.9127 vs 0.9137 for Random Forest and 0.9145 for GBT) at a fraction of the training time.
4. The share of slow complaints goes from about 61% in January to about 45% in June-September and back to about 57% in December.
5. The order of magnitude of resolution time is predictable, the exact hours are not.

**Recommendations**

1. Use the classifier at intake to flag complaints likely to take more than 6 hours, so agencies can set expectations or prioritise follow-up.
2. Review the agencies with the highest share of slow complaints (HPD 97.9%, DSNY 85.6%, DOB 85.0%), keeping in mind that some complaint types are slow by nature.
3. Retrain the model periodically, ideally on several years of data, because of the seasonal drift.
### 8.8 Limitations 
- The 6-hour threshold is a modelling choice; other thresholds change the class balance.
- No hyperparameter tuning was performed, and Random Forest and GBT use different capacity settings, so their training times are not strictly comparable.
- Training times were measured on free Google Colab and vary slightly between runs.

## 9. Task 6 — Streaming: Kafka + Spark Structured Streaming (Completed)

**Task:** Simulate and ingest incoming NYC 311 service requests as a fault-tolerant real-time/near-real-time stream using **Apache Kafka** as the message broker and **PySpark Structured Streaming** as the consumer, running on a **12-hour schedule with HDFS checkpointing**, live cleaning, and Parquet aggregations. Full operational runbook: [src/streaming/STREAMING.md](src/streaming/STREAMING.md).

### 9.1 End-to-End Streaming Architecture

```text
[Cleaned Parquet 2025] ──► src/streaming/producer.py (Arrow batch replay + atomic checkpoint) ──┐
                                                                                                ├──► Kafka Broker (localhost:9092)
[NYC Open Data API]    ──► src/streaming/live_producer.py (keyset paging + SQLite WAL dedup) ───┘      Topic: `nyc311_dec`
                                                                                                              │
                                                                                                              ▼ (Every 12 hours + HDFS Checkpoint)
                                                                                                src/streaming/spark_consumer.py
                                                                                                (Task 2 live cleaning + dedup + aggs)
                                                                                                              │
                                                        ┌─────────────────────────────────────────────────────┼─────────────────────────────────────────────────────┐
                                                        ▼                                                     ▼                                                     ▼
                                    /nyc311/streaming/raw_cleaned/                     /nyc311/streaming/aggregations/                           /nyc311/streaming/checkpoints/
                                    (Snappy Parquet partitioned by                     ├── by_borough_window/  (1-hour window × borough)         └── nyc311_consumer/
                                     year / month / ingest_date)                       └── by_complaint_type/  (borough × agency × complaint)        (exact Kafka offsets)
```

| Component | File | Role & Key Capabilities |
| :--- | :--- | :--- |
| **Parquet Replay Producer** | [src/streaming/producer.py](src/streaming/producer.py) | Streams Task 2 cleaned Parquet (`data/processed/nyc311_2025_cleaned`) in memory-efficient PyArrow record batches (`pyarrow.dataset`) into Kafka with idempotent Snappy-compressed delivery, `BufferError` backpressure handling, `--rate`/`--limit`/`--batch-size` controls, and resumable `data/streaming_state/replay_checkpoint.json` |
| **Live API Producer** | [src/streaming/live_producer.py](src/streaming/live_producer.py) | Polls NYC Open Data (`erm2-nwe9`) using composite keyset pagination `(created_date, unique_key)` in NYC local time (`America/New_York`), deduplicates via batched SQLite WAL (`sent_keys.db`), verifies Kafka delivery callbacks before committing state, handles exponential backoff retries + 2-day late-arrival lookback, and supports continuous polling or `--once` |
| **Message Broker** | Apache Kafka 3.9.2 (Scala 2.13) + ZooKeeper ([src/streaming/kafka_server.properties](src/streaming/kafka_server.properties)) | Single-node broker on `localhost:9092` (7-day retention, 1 partition, replication factor 1, writable `log.dirs=C:/Users/youse/kafka-data/kafka-logs`) |
| **Spark Streaming Consumer** | [src/streaming/spark_consumer.py](src/streaming/spark_consumer.py) | PySpark Structured Streaming consumer (`spark-sql-kafka-0-10`, auto-matched to installed PySpark version): parses JSON, applies Task 2 cleaning rules on live records, deduplicates per micro-batch, writes partitioned Snappy Parquet + 2 aggregation tables to HDFS (or local), supports **12-hour continuous trigger** (`--mode continuous --interval-hours 12`), **one-shot drain** (`--mode available-now`), and **live demo display** (`--show-live --interval-seconds 5`) |
| **12-Hour Scheduler** | [infra/streaming/schedule_consumer_12h.ps1](infra/streaming/schedule_consumer_12h.ps1) | Optional Windows Task Scheduler script to trigger `spark_consumer.py --mode available-now` every 12 hours automatically without keeping a JVM open 24/7 |
| **Centralized Config** | [config/spark_config.yaml](config/spark_config.yaml) (`streaming:` section) | Configures Kafka bootstrap server, topic `nyc311_dec`, `spark_kafka_package: auto`, `trigger_interval_hours: 12`, `driver_host: 127.0.0.1`, and HDFS/local output & checkpoint paths |

**Kafka Message Contract (`nyc311_dec`):**
- **Format:** Compact UTF-8 JSON; Kafka message key = `unique_key` (string).
- **16 Standardized Fields:** `unique_key`, `created_date`, `closed_date`, `agency`, `agency_name`, `complaint_type`, `descriptor`, `location_type`, `incident_zip`, `incident_address`, `city`, `status`, `borough`, `open_data_channel_type`, `latitude` (`double`), `longitude` (`double`).

### 9.2 Live Data Cleaning & Aggregations in Spark Consumer
Because live API records arrive uncleaned (unlike the Task 2 Parquet archive), `spark_consumer.py` applies the exact Task 2 data-quality rules inside every streaming micro-batch before writing to HDFS:
1. **Hidden Missing Normalization:** Trims all 12 string fields and converts `""`, `"unspecified"`, `"n/a"`, `"na"`, and `"0 unspecified"` (case-insensitive) to `NULL`.
2. **Timestamp & Date-Order Validation:** Parses `created_date` and `closed_date` to `TIMESTAMP`; coerces impossible records (`closed_date < created_date`) to `closed_date = NULL`.
3. **NYC Geospatial Bounds:** Validates `latitude` ∈ `[40.4, 41.0]` and `longitude` ∈ `[-74.3, -73.6]` as `DOUBLE` (out-of-range coordinates coerced to `NULL`).
4. **Per-Batch Deduplication & Partitioning:** Deduplicates by `unique_key` inside each micro-batch and derives `year`, `month`, and `ingest_date` for Hive-partitioned storage.
5. **Three Parquet Outputs Written per Batch (`foreachBatch`):**
   - **Cleaned Events:** `hdfs://localhost:9000/nyc311/streaming/raw_cleaned/` (partitioned by `year`, `month`, `ingest_date`).
   - **Hourly Borough Time-Window Aggregations:** `hdfs://localhost:9000/nyc311/streaming/aggregations/by_borough_window/` (`window_start`, `window_end`, `borough`, `complaint_count`, `batch_id`, `processed_at`).
   - **Complaint-Type & Agency Aggregations:** `hdfs://localhost:9000/nyc311/streaming/aggregations/by_complaint_type/` (`borough`, `agency`, `complaint_type`, `complaint_count`, `batch_id`, `processed_at`).

### 9.3 Source Characteristics & Checkpointing Strategy
- **Source Cadence:** NYC Open Data updates `erm2-nwe9` **daily** (exact publish hour undocumented), and the newest record typically lags ~1 day behind wall-clock time; seeing `new messages sent: 0` between daily refreshes is expected behavior.
- **Three-Layer Fault-Tolerant Checkpointing:**
  1. **Live Producer Checkpoint:** `data/streaming_state/live_checkpoint.json` (written atomically via `.tmp` + `os.replace`) + `data/streaming_state/sent_keys.db` (SQLite WAL). Keys are committed only after Kafka's delivery callback confirms **0 errors**. On restart after downtime, polling resumes from `last_successful_poll_nyc - 2 days` (not `now - 2 days`), guaranteeing zero skipped days and full late-record capture.
  2. **Replay Producer Checkpoint:** `data/streaming_state/replay_checkpoint.json` stores the exact last confirmed Parquet row index so pausing (`Ctrl+C`) and resuming continues seamlessly.
  3. **Spark Structured Streaming Checkpoint:** `hdfs://localhost:9000/nyc311/streaming/checkpoints/nyc311_consumer` (or `data/streaming_state/checkpoints/nyc311_consumer` in local mode) persists exact Kafka partition offsets in HDFS (`offsets/0`, `offsets/1`, ...), ensuring every 12-hour run processes only newly arrived messages with zero duplicates and zero lost records across restarts.

### 9.4 Verified End-to-End Execution Results
- **Live API Backfill (`nyc311_dec`, 2026-12-01 to 2026-12-12):** Loaded **126,762 messages** (~11,400 requests/day, matching the 2025 daily average). Live API connectivity, 16-column normalization, and SQLite WAL deduplication were verified directly against `https://data.cityofnewyork.us/resource/erm2-nwe9.json`.
- **End-to-End Local Cluster Verification (Kafka 3.9.2 + PySpark 3.5.5 + HDFS 3.3.6):**
  - **Batch 0 (`producer.py --limit 5000` -> `spark_consumer.py --storage hdfs --mode available-now`):** Processed **5,000 cleaned messages**, wrote partitioned Snappy Parquet to `/nyc311/streaming/raw_cleaned/year=2025/month=1/ingest_date=2026-12-14/` plus both aggregation tables, and persisted HDFS checkpoint `/nyc311/streaming/checkpoints/nyc311_consumer/offsets/0` = `{"nyc311_dec":{"0":5000}}`.
  - **Batch 1 (Restart & Checkpoint Resume Test — `+1,000` new messages with `--show-live`):** Producer resumed cleanly from row `5,000` to `6,000`; Spark resumed from HDFS offset `5000` and processed **only the 1,000 new messages** (`0` duplicates):

| Live Borough Summary (Batch 1 — 1,000 msgs) | Complaints | Live Top 5 Complaint Types (Batch 1) | Complaints |
| :--- | ---: | :--- | ---: |
| **BRONX** | 432 | **Noise - Residential** | 371 |
| **BROOKLYN** | 216 | **HEAT/HOT WATER** | 246 |
| **MANHATTAN** | 170 | **Illegal Parking** | 99 |
| **QUEENS** | 164 | **Blocked Driveway** | 45 |
| **STATEN ISLAND** | 18 | **Noise** | 29 |

### 9.5 Evolution & Comparison: Initial `streaming-kafka` Draft (`7558feb`) vs. Final Production Streaming (`8e2d27a` / `main`)

The initial `streaming-kafka` branch commit (`7558feb` — *Task 6 Part 1*) laid the groundwork for Kafka producers and docs, while the finalized streaming release (`8e2d27a`, merged into `main`) resolved critical runtime/data-integrity issues and completed the full Spark consumer, checkpointing, and scheduling pipeline:

| Dimension | Initial `streaming-kafka` Draft (`7558feb`) | Final Production Implementation (`8e2d27a` / `main`) | Why This Matters |
| :--- | :--- | :--- | :--- |
| **Spark Structured Streaming Consumer** | Missing (`TODO` in `STREAMING.md`) | Full [src/streaming/spark_consumer.py](src/streaming/spark_consumer.py) with live cleaning, 1-hour borough windows, complaint/agency aggregations, Snappy Parquet output & HDFS checkpointing | Completes the end-to-end Kafka -> Spark -> HDFS streaming loop |
| **12-Hour Scheduling** | Not implemented | Built-in `--mode continuous --interval-hours 12` trigger + `--mode available-now` + [infra/streaming/schedule_consumer_12h.ps1](infra/streaming/schedule_consumer_12h.ps1) (plus `--interval-seconds` & `--show-live` for demos) | Supports both 24/7 continuous Spark triggers and low-memory Windows Task Scheduler runs |
| **`producer.py` Execution & Role** | Imported non-existent `kafkaSender` (`ModuleNotFoundError`); polled API instead of Parquet (contradicting docs); called `flush()` + SQLite `commit()` on **every single row**; used `producer.close()` (incompatible with `confluent-kafka`) | True **Parquet Replay Producer** using `confluent-kafka` directly + `pyarrow.dataset` streaming batches, idempotent Snappy batch delivery, `--rate`/`--limit`, and atomic `replay_checkpoint.json` | Eliminates crash on startup and speeds throughput from hours to seconds while matching `STREAMING.md` |
| **`live_producer.py` Pagination & Data Integrity** | Used `created_date > last` only (risked **dropping rows sharing identical timestamps** on 5,000-row page boundaries); missed late-arriving records; no delivery error verification before saving state; leaked `open()` handles; unused `pandas` import | Composite keyset pagination `(created_date, unique_key)` + **batched SQLite WAL dedup** (`executemany` committed only after Kafka delivery callbacks confirm 0 errors) + `BufferError` handling + exponential backoff retries | Guarantees zero lost rows on busy timestamps, zero silent Kafka failures, and fast batch throughput |
| **Downtime & Timezone Handling** | Used machine local `datetime.now()` (UTC+2 vs NYC UTC-5) and skipped missed days if stopped longer than `LOOKBACK_DAYS` (2 days) | Anchored to `America/New_York` timezone; resumes from `last_successful_poll_nyc - lookback_days` with atomic `.tmp` + `os.replace` checkpointing | Prevents 7-hour timezone drift and guarantees zero skipped days after multi-day outages |
| **Portability & Windows Fixes** | Hardcoded `D:/live_state_dec.json` and `D:/kafka-data/kafka-logs`; ZooKeeper `/tmp/zookeeper` failed on non-admin `C:\`; Spark failed on hostnames with `_` and unset `HADOOP_HOME`; `confluent-kafka` missing from `requirements.txt` and state files not in `.gitignore` | Portable `data/streaming_state/` default + CLI flags; writable `C:/Users/youse/kafka-data/` paths; auto-sets `HADOOP_HOME`, `spark.driver.host=127.0.0.1`, and `spark_kafka_package: auto`; updated `requirements.txt`, `spark_config.yaml`, and `.gitignore` | Works cleanly out-of-the-box on Windows without hardcoded drive failures or committing SQLite/checkpoint files to Git |

### 9.6 Limitations
- **Near Real-Time Source:** Because NYC Open Data publishes updates once per day with ~1-day lag, live API streaming is **near real-time** rather than sub-second; `producer.py` (Parquet replay) is provided for high-throughput live demonstrations.
- **Single-Broker Topology:** Local Kafka (`replication-factor = 1`, `partitions = 1`) and single-node HDFS demonstrate the complete streaming, cleaning, aggregation, and checkpointing mechanics without multi-broker high availability.
- **Windows Compatibility Notes:** PySpark 3.5.x pairs with **Java 8 + Python 3.11** (Spark 4.x requires Java 17+); on Windows 11 set `KAFKA_HEAP_OPTS` before launching Kafka scripts, and use a writable folder for ZooKeeper `dataDir` instead of `/tmp/zookeeper`.

---

## 10. Quickstart Guide (Reproduce on Your Machine)

### Step 1 — Install Dependencies & Download 2025 Raw CSV
```bat
pip install -r requirements.txt
python src\etl\fetch_nyc311_2025.py
```
- Takes ~15–30 minutes (automatic retries on HTTP 503/timeouts; resume with `python src\etl\fetch_nyc311_2025.py YYYY-MM-DD`).
- If the repository is inside OneDrive, pause OneDrive or stage the CSV outside OneDrive so the 2.4 GB file is not synced.

### Step 2 — Start HDFS & Upload Raw CSV
Open **Command Prompt (Run as Administrator)**:
```bat
cd C:\hadoop-3.3.6\sbin
start-dfs.cmd
```
Then bootstrap HDFS directories and upload the raw CSV:
```powershell
.\infra\hdfs\bootstrap_hdfs.ps1 -RawCsvPath "data\raw\nyc311_2025.csv"
```

### Step 3 — Run Cleaning, Domain Separation & Parquet Conversion
- **Option A — PySpark Python Script (HDFS mode):**
  ```bat
  python src\etl\clean_and_split_nyc311.py --config config\spark_config.yaml --mode hdfs
  ```
- **Option B — PySpark Python Script (Local mode) + HDFS upload:**
  ```powershell
  python src\etl\clean_and_split_nyc311.py --config config\spark_config.yaml --mode local
  .\infra\hdfs\bootstrap_hdfs.ps1 -ProcessedDir "data\processed"
  ```
- **Option C — Interactive Jupyter Notebook:** Open [notebooks/02_data_cleaning_and_parquet_etl.ipynb](notebooks/02_data_cleaning_and_parquet_etl.ipynb).

### Step 4 — Run the MapReduce Job
Run these on Windows with HDFS started (`start-dfs.cmd`). The mapper and reducer are copied to a path without spaces, because the Windows user name contains a space and breaks Hadoop's local mode.

**1. Export Parquet to CSV and upload to HDFS** (PowerShell, from the project folder)

```powershell
python src\mapreduce\parquet_to_csv.py "data\clean_parquet" data\clean_csv
hdfs dfs -mkdir -p /nyc311/clean_csv
cd data\clean_csv
hdfs dfs -put part_*.csv /nyc311/clean_csv/
cd ..\..
```

**2. Copy the scripts to a path without spaces**

```powershell
mkdir C:\mr
Copy-Item src\mapreduce\mapper.py C:\mr\
Copy-Item src\mapreduce\reducer.py C:\mr\
```

**3. Run the job with a combiner** (Command Prompt, as one line)

```bat
set HADOOP_USER_NAME=silvana
hadoop jar C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.2.4.jar -D "mapreduce.framework.name=local" -D "hadoop.tmp.dir=C:/hadooptmp" -input /nyc311/clean_csv -output /nyc311/output/cc_combiner -mapper "python C:/mr/mapper.py" -combiner "python C:/mr/reducer.py" -reducer "python C:/mr/reducer.py" > C:\mr\job_combiner.log 2>&1
```

For the run without a combiner, remove the `-combiner` option and use a new output folder (for example `/nyc311/output/complaint_count`). For the scalability runs, change `-input` to `/nyc311/clean_csv/part_01.csv`, `part_0[1-3].csv` or `part_0[1-6].csv`.

**4. Check and read the result**

```bat
findstr /i "Traceback Exception successfully" C:\mr\job_combiner.log
hdfs dfs -cat /nyc311/output/cc_combiner/part-00000
```

The job log prints `completed successfully` on success. The output folder must not exist before a run; remove it with `hdfs dfs -rm -r <folder>` to rerun.

### Step 5 — Train the ML Models

**Environment:** Google Colab (Python 3, Java included) or any machine with Java 8/11/17 installed.

1. Upload `nyc311_2025_cleaned-*.zip` to the Colab session (or place the extracted folder `nyc311_2025_cleaned/` next to the notebook).
2. Open the ML notebook and run all cells in order from the top:
   - install PySpark and extract the data,
   - start the Spark session (`spark.driver.memory = 8g`),
   - build the label, split, features and the preprocessing pipeline,
   - train and evaluate Logistic Regression, Random Forest and GBT, compare them, then train the      regression model.
3. The notebook ends with `spark.stop()`.
4. Required libraries: pyspark (tested with 4.0.5), pandas, matplotlib

Notes:
- Run cells in order; later cells depend on `train_prepared` and `test_prepared`.
- Random Forest training takes roughly 6 minutes on free Colab; Logistic Regression under 1 minute.
- All random components use `seed=42`.

---

### Step 6 — Run the Streaming Pipeline (Kafka + 12-Hour Spark Consumer)
Full step-by-step setup: [src/streaming/STREAMING.md](src/streaming/STREAMING.md).

1. **Start HDFS** (Administrator CMD: `cd C:\hadoop-3.3.6\sbin && start-dfs.cmd`), **ZooKeeper**, and **Kafka Broker** (`src/streaming/kafka_server.properties`), then create topic `nyc311_dec`.
2. **Start a Producer** (choose one):
   ```bat
   :: Live NYC Open Data API -> Kafka (add --once for a single catch-up pass)
   python src\streaming\live_producer.py --start-date 2026-12-01T00:00:00 --poll-interval 60

   :: Cleaned Parquet Replay -> Kafka (ideal for controlled demos)
   python src\streaming\producer.py --limit 10000 --rate 2000
   ```
3. **Start the Spark Structured Streaming Consumer** (HDFS Parquet + Checkpoint):
   ```bat
   :: Production: continuous 12-hour trigger
   python src\streaming\spark_consumer.py --storage hdfs --mode continuous --interval-hours 12

   :: One-shot drain (or register 12-hour Windows Scheduled Task via infra/streaming/schedule_consumer_12h.ps1)
   python src\streaming\spark_consumer.py --storage hdfs --mode available-now

   :: Live demo mode (prints incoming sample + borough/complaint tables every 5 seconds)
   python src\streaming\spark_consumer.py --storage hdfs --mode continuous --interval-seconds 5 --show-live
   ```
4. **Verify outputs & checkpoint on HDFS:**
   ```bat
   hdfs dfs -ls -R -h /nyc311/streaming
   ```

---

## 11. Project Roadmap

- [x] **Task 1 — Problem Definition & HDFS:** Define scope, configure Hadoop/HDFS, ingest 2025 dataset (3.66M rows, 2.37 GB) into `/nyc311/raw/`.
- [x] **Task 2 — Data Cleaning, Domain Separation & Parquet ETL:** Normalize hidden nulls, separate all 10 sparse columns into 6 clean domain Parquet datasets, validate dates/coordinates/types, and write partitioned Snappy Parquet to `/nyc311/processed/`.
- [x] **Task 3 — Exploratory Data Analysis (EDA) & Charts:** Analyze temporal surges, borough/precinct hotspots, agency SLAs, and domain-specific insights.
- [x] **Task 4 — Distributed Processing & Performance Evaluation:** Implement Hadoop MapReduce (`src/mapreduce/`), PySpark DataFrame/SQL/RDD (`src/spark/`), and cross-engine scalability & correctness benchmarks (`docs/phase3_pyspark_and_performance.md`).
- [x] **Task 5 — Machine Learning (ML):** Classify complaints as fast or slow to resolve with Logistic Regression, Random Forest and GBT, and predict resolution time with Linear Regression.
- [x] **Task 6 — Streaming:** Ingest live & replayed 311 events via Kafka (`nyc311_dec`) into a 12-hour PySpark Structured Streaming consumer with live cleaning, aggregations, HDFS Parquet output, and fault-tolerant checkpointing.

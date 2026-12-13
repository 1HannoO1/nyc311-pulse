# NYC 311 Pulse

> **End-to-End Big Data Storage, Cleaning, Domain Separation & Analytics on New York City's 311 Service Requests (2025)**

*Living Document — This README introduces the dataset and problem statement, documents our HDFS storage and Task 2 cleaning/domain-separation Parquet pipeline, summarizes verified 2025 findings, and tracks project milestones.*

---

## 1. About the Dataset

New York City's **311** is the city's central 24/7 non-emergency hotline and digital portal connecting over 8 million residents, businesses, and visitors with municipal agencies. Every day, thousands of citizens report everyday urban issues—from illegal parking, residential noise, and heat/hot water outages to street defects, water leaks, park maintenance, and taxi complaints.

The full **NYC 311 Service Requests (2020–Present)** portal dataset (`erm2-nwe9`) exceeds **23.4 million rows**. To enable full end-to-end distributed processing across all phases on local Hadoop/Spark setups, **NYC 311 Pulse** uses the complete **2025 calendar year snapshot**:

- **Volume:** **3,655,759** verified service requests (`2025-01-01` through `2025-12-31`), `0` duplicate keys.
- **Raw Schema:** **44 columns** (`2.37 GB` / `2,549,693,638` bytes uncompressed CSV).
- **Processed Schema:** **24 clean core columns** (partitioned by `year`/`month`, **252.63 MB** Snappy Parquet — **90.1% compression**) plus **6 dedicated domain-specific Parquet datasets** (**17.42 MB**) preserving all 10 sparse domain attributes with zero data loss.

*(For the complete 44-column data dictionary, missingness profile, and Parquet schemas, see [data/README.md](data/README.md).)*

---

## 2. Problem Definition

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
                     └──► [Task 5–6: Spark ML & Streaming]
```

| Layer | Technology / Location | Purpose |
| :--- | :--- | :--- |
| **Data Ingestion** | NYC Open Data SODA API ([src/etl/fetch_nyc311_2025.py](src/etl/fetch_nyc311_2025.py)) | Daily paginated pull of 2025 requests with safe `location` string normalization |
| **Distributed Storage** | Apache Hadoop HDFS 3.3.6 ([infra/hdfs/](infra/hdfs/), [docs/hdfs_storage.md](docs/hdfs_storage.md)) | Block-distributed storage for raw CSV (`/nyc311/raw/`) and Snappy Parquet (`/nyc311/processed/`) |
| **Cleaning & Parquet ETL** | Apache Spark ([src/etl/clean_and_split_nyc311.py](src/etl/clean_and_split_nyc311.py)) | Hidden-missing normalization, domain separation, type enforcement, coordinate & date validation |
| **Configuration** | YAML ([config/spark_config.yaml](config/spark_config.yaml)) | Centralized Spark memory, shuffle, Parquet compression, HDFS URIs, and cleaning bounds |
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
│   └── data_cleaning_and_domains.md             # Task 2 cleaning audit, domain split & Parquet report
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
│   ├── mapreduce/                               # Hadoop MapReduce jobs (Task 4)
│   └── streaming/
│       ├── kafka_server.properties              # Kafka broker configuration (localhost:9092)
│       ├── live_producer.py                     # Live NYC Open Data API -> Kafka producer (keyset + SQLite dedup)
│       ├── producer.py                          # Cleaned Parquet replay -> Kafka producer (resumable checkpoint)
│       ├── spark_consumer.py                    # 12-hour Spark Structured Streaming consumer + checkpoint -> HDFS Parquet
│       └── STREAMING.md                         # Task 6 Kafka + Spark Streaming setup & runbook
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

### 2025 Dataset Highlights (From Cleaned Parquet)
- **Top Boroughs:** Brooklyn (`1,078,420` — 29.5%), Queens (`878,290` — 24.0%), Bronx (`836,872` — 22.9%), Manhattan (`725,221` — 19.8%), Staten Island (`134,348` — 3.7%).
- **Top Agencies:** NYPD (`1,717,594` — 47.0%), HPD (`774,590` — 21.2%), DSNY (`326,780` — 8.9%), DOT (`212,103` — 5.8%), DEP (`197,805` — 5.4%).
- **Top Complaint Types:** Illegal Parking (`577,257`), Noise - Residential (`463,349`), HEAT/HOT WATER (`315,948`), Noise - Street/Sidewalk (`173,049`), Blocked Driveway (`172,723`).
- **Resolution & Channels:** `98.58%` of 2025 requests are `Closed`; `42.8%` were submitted `ONLINE`, `26.5%` by `PHONE`, and `23.4%` via `MOBILE`.

---

## 7. Quickstart Guide (Reproduce on Your Machine)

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

---

## 8. Project Roadmap

- [x] **Task 1 — Problem Definition & HDFS:** Define scope, configure Hadoop/HDFS, ingest 2025 dataset (3.66M rows, 2.37 GB) into `/nyc311/raw/`.
- [x] **Task 2 — Data Cleaning, Domain Separation & Parquet ETL:** Normalize hidden nulls, separate all 10 sparse columns into 6 clean domain Parquet datasets, validate dates/coordinates/types, and write partitioned Snappy Parquet to `/nyc311/processed/`.
- [ ] **Task 3 — Exploratory Data Analysis (EDA) & Charts:** Analyze temporal surges, borough/precinct hotspots, agency SLAs, and domain-specific insights.
- [ ] **Task 4 — MapReduce:** Implement and run distributed Hadoop MapReduce jobs over the dataset (`src/mapreduce/`).
- [ ] **Task 5 — Machine Learning (ML):** Build predictive models (e.g., complaint classification, resolution-time prediction, or surge forecasting).
- [ ] **Task 6 — Streaming:** Simulate and process live incoming 311 service requests as a real-time data stream.

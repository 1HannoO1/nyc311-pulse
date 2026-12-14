# Phase 3: PySpark Distributed Analytics & Performance Evaluation

*Report section: Phase 3 — PySpark Implementation & Cross-Engine Performance Comparison. NYC 311 Pulse, 2025 service requests.*

![Phase 3 Performance Comparison](../reports/phase3_performance_comparison.png)

---

## 1. Analytical Task & Workload Equivalence

To evaluate **Hadoop MapReduce**, **PySpark (RDD, DataFrame, Spark SQL)**, and **Pandas** fairly, every engine executed the exact same analytical task defined in [mapreduce_report_section.md](mapreduce_report_section.md):

> **Count the number of 311 service requests per `complaint_type` across the 2025 dataset**, skipping null or empty `complaint_type` values and preserving exact letter case (e.g., keeping `PLUMBING` and `Plumbing` as separate keys).

- **Full-Year Input (12 months):** `3,655,759` records (`42` skipped due to missing `complaint_type`, **`3,655,717`** counted across **`197`** distinct complaint types).
- **Equivalent Input Formats:**
  - **7-Column Headerless CSV (`~320 MB`, 12 monthly files):** Identical format and column layout (`unique_key, created_date, closed_date, agency, complaint_type, borough, status`) used by Hadoop Streaming MapReduce.
  - **Columnar Snappy Parquet (`252.63 MB`, partitioned by `year=2025/month=1..12`):** Native Phase 2 cleaned output, tested with Pandas, PySpark RDD, PySpark DataFrame, and Spark SQL to quantify columnar storage and predicate/column pruning gains.
- **No Sampling Required:** All engines processed **100% of the 2025 snapshot** (up to `3,655,759` rows) without sampling, avoiding sampling variance. *(Note: On the full 2020–Present NYC Open Data portal of 23.4M+ rows, Pandas single-machine memory limits would require either chunked/out-of-core processing or stratified sampling, whereas Spark scales horizontally without sampling.)*

---

## 2. PySpark Implementation (`src/spark/complaint_count_spark.py`)

The PySpark implementation provides three equivalent counting pipelines plus extended distributed transformations and aggregations:

1. **PySpark DataFrame API (`count_with_dataframe`):**
   - Projects only `complaint_type` (column pruning on Parquet), trims whitespace, filters non-null/non-empty strings, and runs `groupBy("complaint_type").agg(F.count("*"))`.
   - Executed entirely inside the JVM via **Catalyst Optimizer** and **Tungsten** binary memory management.
2. **Spark SQL (`count_with_spark_sql`):**
   - Registers the DataFrame as a temporary view (`nyc311_cleaned`) and executes a SQL `SELECT TRIM(complaint_type), COUNT(*) ... GROUP BY` query, compiling to the same Catalyst physical plan as the DataFrame API.
3. **PySpark RDD API (`count_with_rdd`):**
   - Maps each record to `(complaint_type, 1)` and aggregates with `.reduceByKey(lambda a, b: a + b)`, which performs **map-side combining** before shuffling (analogous to the Hadoop MapReduce Combiner).
4. **Extended Distributed Transformations & Aggregations (`run_extended_aggregations`):**
   - **Borough Resolution Time Summary (DataFrame API):** Computes `resolution_hours = (unix_timestamp(closed_date) - unix_timestamp(created_date)) / 3600` for closed requests and aggregates total requests, closed requests, mean, and approximate median (`percentile_approx`) resolution time per borough.
   - **Top 10 Agencies (Spark SQL):** Aggregates total volume, closed count, and closure rate (`closed_pct`) per agency.

### Extended Aggregation Highlights (Full 2025 Dataset)

| Borough | Total Requests | Closed Requests | Avg Resolution (hrs) | Median Resolution (hrs) |
| :--- | ---: | ---: | ---: | ---: |
| **BROOKLYN** | 1,078,420 | 1,063,551 | 210.03 | 6.10 |
| **QUEENS** | 878,290 | 861,149 | 279.12 | 4.05 |
| **BRONX** | 836,872 | 831,911 | 171.94 | 9.30 |
| **MANHATTAN** | 725,221 | 709,491 | 316.46 | 9.95 |
| **STATEN ISLAND** | 134,348 | 132,130 | 276.95 | 15.24 |

*(Saved to `src/spark/results/borough_summary.csv` and `src/spark/results/top_agencies_summary.csv`.)*

---

## 3. Correctness Verification

All outputs on the full 12-month dataset (`3,655,759` rows) were compared key-for-key against the Hadoop MapReduce ground truth (`src/mapreduce/results/complaint_count.txt`):

| Implementation | Format | Distinct Keys | Total Emitted | Exact Match vs MapReduce |
| :--- | :--- | ---: | ---: | :---: |
| **Hadoop MapReduce (Combiner & No-Combiner)** | CSV | 197 | 3,655,717 | Baseline |
| **Pandas** | CSV & Parquet | 197 | 3,655,717 | **100% Exact Match** |
| **PySpark DataFrame** | CSV & Parquet | 197 | 3,655,717 | **100% Exact Match** |
| **Spark SQL** | CSV & Parquet | 197 | 3,655,717 | **100% Exact Match** |
| **PySpark RDD** | CSV & Parquet | 197 | 3,655,717 | **100% Exact Match** |

---

## 4. Performance Comparison & Scalability (`src/spark/benchmark_phase3.py`)

To match the exact four input sizes tested in Hadoop MapReduce (`scale_1`, `scale_3`, `scale_6`, and full 12 months), all engines were benchmarked on the identical monthly subsets:
- **1 Month** (`month=10`): `336,697` rows
- **3 Months** (`month=10, 11, 12`): `973,803` rows
- **6 Months** (`month=10, 11, 12, 1, 2, 3`): `1,858,748` rows
- **12 Months** (`month=1..12`): `3,655,759` rows

*(Spark was warmed up once before timing; Pandas, Spark DataFrame, and Spark SQL report the median of 3 runs; PySpark RDD reports the median of 2 runs; Hadoop MapReduce timings are from the verified HDFS local-mode logs.)*

### A. Full 12-Month Execution Time (3,655,759 Rows)

| Engine | Input Format | Median Time (s) | Individual Runs (s) | Speedup vs MapReduce |
| :--- | :--- | ---: | :--- | ---: |
| **Spark SQL** | Parquet | **0.449** | `0.449, 0.427, 0.488` | **50.6×** |
| **PySpark DataFrame** | Parquet | **0.482** | `0.477, 0.537, 0.482` | **47.1×** |
| **Pandas** | Parquet | **0.500** | `0.506, 0.428, 0.500` | **45.4×** |
| **Pandas** | CSV | **1.345** | `1.359, 1.345, 1.266` | **16.9×** |
| **Spark SQL** | CSV | **1.663** | `1.664, 1.549, 1.668` | **13.7×** |
| **PySpark DataFrame** | CSV | **1.831** | `1.488, 1.899, 1.831` | **12.4×** |
| **Hadoop MapReduce** | CSV | **22.700** | `22.7` (with combiner) | 1.0× (baseline) |
| **PySpark RDD** | CSV | **23.423** | `23.217, 23.629` | 0.97× |
| **PySpark RDD** | Parquet | **24.448** | `24.690, 24.205` | 0.93× |

### B. Scalability Across Input Sizes (Median Seconds)

| Engine (Format) | 1 Month (0.34M) | 3 Months (0.97M) | 6 Months (1.86M) | 12 Months (3.66M) | Scaling Behavior |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **Pandas (Parquet)** | 0.051 | 0.116 | 0.228 | 0.500 | Linear with rows (~10× from 1M to 12M) |
| **Pandas (CSV)** | 0.108 | 0.343 | 0.636 | 1.345 | Linear with rows (~12.5× from 1M to 12M) |
| **PySpark DataFrame (Parquet)** | 0.558 | 0.419 | 0.432 | 0.482 | Near-flat; parallelizes across 12 partitions |
| **Spark SQL (Parquet)** | 0.406 | 0.326 | 0.368 | 0.449 | Near-flat; catches/beats Pandas at 3.66M |
| **PySpark DataFrame (CSV)** | 1.139 | 0.637 | 0.935 | 1.831 | Sub-linear up to 6M, then scales with I/O |
| **Spark SQL (CSV)** | 0.518 | 0.635 | 0.919 | 1.663 | Sub-linear up to 6M, then scales with I/O |
| **PySpark RDD (CSV)** | 4.083 | 6.574 | 11.862 | 23.423 | Linear; dominated by Python worker serialization |
| **PySpark RDD (Parquet)** | 10.629 | 15.480 | 15.731 | 24.448 | Linear; JVM-to-Python `Row` pickling overhead |
| **Hadoop MapReduce (CSV)** | 4.000 | 8.000 | 13.000 | 22.700 | Linear; disk-backed shuffle + Python streaming |

---

## 5. Key Analytical Findings

1. **PySpark DataFrame / Spark SQL vs. PySpark RDD (~48×–50× faster on Parquet, ~13× faster on CSV):**
   DataFrames and Spark SQL compile queries through **Catalyst** and execute in **JVM/Tungsten** without Python-JVM serialization. By contrast, PySpark RDDs serialize every row between the JVM and Python worker processes, resulting in ~23–24s on 3.66M rows—virtually identical to Hadoop Streaming Python (`22.7s`).
2. **Parquet vs. CSV (~2.7×–3.8× faster):**
   Columnar Snappy Parquet allows both PySpark (`0.482s` vs `1.831s`) and Pandas (`0.500s` vs `1.345s`) to read only the `complaint_type` column and skip CSV text parsing.
3. **Pandas vs. PySpark Crossover Point:**
   On small data (`336K` rows), Pandas (`0.051s`) is ~10× faster than Spark (`0.558s`) because Spark pays fixed JVM task-scheduling overhead. As volume grows to **3.66M rows**, Pandas scales linearly to `0.500s`, while Spark SQL (`0.449s`) and PySpark DataFrame (`0.482s`) stay nearly flat and **surpass Pandas** on Parquet—demonstrating why Spark is superior for larger datasets.
4. **Hadoop MapReduce vs. Spark on Local Hardware:**
   Hadoop Streaming writes intermediate map outputs to disk and spawns external Python processes per split (`22.7s`), whereas Spark DataFrame/SQL keeps intermediate stages in memory inside the JVM (`1.83s` on CSV, `0.45s` on Parquet).

---

## 6. Limitations

- **Single-Machine Execution (`local[*]` / Hadoop `local` mode):** Both Spark and Hadoop ran on a single Windows machine rather than a multi-node YARN cluster. Network shuffle and multi-node horizontal scaling are not measured here.
- **Warm JVM vs. Cold Startup:** Spark benchmarks measure query execution after SparkSession initialization (`spark` already running), whereas Hadoop MapReduce log times include JVM + Python process startup per job.
- **Memory Ceiling for Pandas:** The 3.66M-row single-column workload fits easily in RAM for Pandas (`~250 MB` Parquet), so Pandas does not hit out-of-memory limits at this scale; on the full 23.4M+ row multi-year dataset or wider multi-column joins, Pandas would degrade or fail while Spark would spill/distribute cleanly.

"""
NYC 311 Pulse (2025) — Phase 3: Performance & Scalability Benchmark Suite.

Compares:
  1. Pandas (Parquet & 7-column CSV)
  2. Hadoop MapReduce (7-column CSV, from verified HDFS local-mode logs)
  3. PySpark RDD (Parquet & 7-column CSV)
  4. PySpark DataFrame (Parquet & 7-column CSV)
  5. Spark SQL (Parquet & 7-column CSV)

Across 4 input sizes matching the Hadoop MapReduce scalability runs:
  - 1 month  (month=1)       :   336,697 rows
  - 3 months (month=1..3)    :   973,803 rows
  - 6 months (month=1..6)    : 1,858,748 rows
  - 12 months (month=1..12)  : 3,655,759 rows

Also verifies 100% output correctness against `src/mapreduce/results/complaint_count.txt`.

Usage:
    python src/spark/benchmark_phase3.py
"""

import csv
import glob
import io
import json
import os
import statistics
import sys
import time
from pathlib import Path
import pandas as pd
import yaml
from pyspark.sql import SparkSession, functions as F


REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "spark_config.yaml"
PARQUET_BASE = REPO_ROOT / "data" / "processed" / "nyc311_2025_cleaned" / "year=2025"
BENCH_CSV_DIR = REPO_ROOT / "data" / "processed" / "_bench_csv"
MR_RESULT_PATH = REPO_ROOT / "src" / "mapreduce" / "results" / "complaint_count.txt"
OUT_DIR = REPO_ROOT / "src" / "spark" / "results"

CSV_COLS = [
    "unique_key", "created_date", "closed_date",
    "agency", "complaint_type", "borough", "status",
]

# Verified Hadoop MapReduce (with combiner) timings from docs/mapreduce_report_section.md
HADOOP_MR_BENCHMARKS = {
    1: {"rows": 336697, "time_s": 4.0},
    3: {"rows": 973803, "time_s": 8.0},
    6: {"rows": 1858748, "time_s": 13.0},
    12: {"rows": 3655759, "time_s": 22.7},
}

SCALES = [1, 3, 6, 12]

# Exact month partitions corresponding to sorted glob order (month=10, 11, 12, 1, 2, ...)
# used in the Hadoop MapReduce scalability runs (scale_1, scale_3, scale_6, full 12).
SCALE_MONTHS = {
    1: [10],
    3: [10, 11, 12],
    6: [10, 11, 12, 1, 2, 3],
    12: list(range(1, 13)),
}


def ensure_python_env() -> None:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def ensure_bench_csvs() -> None:
    """Export the 12 monthly Parquet partitions to 7-col headerless CSVs (same as parquet_to_csv.py)."""
    BENCH_CSV_DIR.mkdir(parents=True, exist_ok=True)
    for m in range(1, 13):
        out_csv = BENCH_CSV_DIR / f"part_{m:02d}.csv"
        if out_csv.exists():
            continue
        month_dir = PARQUET_BASE / f"month={m}"
        df = pd.read_parquet(month_dir, columns=CSV_COLS)
        df.to_csv(out_csv, index=False, header=False)
        print(f"Exported {out_csv.name}: {len(df):,} rows")


def load_mapreduce_ground_truth() -> dict[str, int]:
    truth: dict[str, int] = {}
    with open(MR_RESULT_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line or "\t" not in line:
                continue
            k, v = line.rsplit("\t", 1)
            truth[k] = int(v)
    return truth


def get_parquet_paths(n_months: int) -> list[str]:
    return [str(PARQUET_BASE / f"month={m}") for m in SCALE_MONTHS[n_months]]


def get_csv_paths(n_months: int) -> list[str]:
    return [str(BENCH_CSV_DIR / f"part_{m:02d}.csv") for m in SCALE_MONTHS[n_months]]


def run_pandas_parquet(paths: list[str]) -> tuple[dict[str, int], int]:
    frames = [pd.read_parquet(p, columns=["complaint_type"]) for p in paths]
    df = pd.concat(frames, ignore_index=True)
    total_rows = len(df)
    s = df["complaint_type"].dropna().astype(str).str.strip()
    s = s[s != ""]
    counts = s.value_counts().to_dict()
    return {str(k): int(v) for k, v in counts.items()}, total_rows


def run_pandas_csv(paths: list[str]) -> tuple[dict[str, int], int]:
    frames = [
        pd.read_csv(
            p,
            header=None,
            usecols=[4],
            names=["complaint_type"],
            dtype={"complaint_type": str},
            keep_default_na=True,
        )
        for p in paths
    ]
    df = pd.concat(frames, ignore_index=True)
    total_rows = len(df)
    s = df["complaint_type"].dropna().astype(str).str.strip()
    s = s[s != ""]
    counts = s.value_counts().to_dict()
    return {str(k): int(v) for k, v in counts.items()}, total_rows


def run_spark_df_parquet(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    df = spark.read.parquet(*paths)
    rows = (
        df.select(F.trim(F.col("complaint_type")).alias("complaint_type"))
        .filter(F.col("complaint_type").isNotNull() & (F.col("complaint_type") != ""))
        .groupBy("complaint_type")
        .count()
        .collect()
    )
    return {r["complaint_type"]: int(r["count"]) for r in rows}


def run_spark_sql_parquet(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    df = spark.read.parquet(*paths)
    df.createOrReplaceTempView("bench_parquet")
    rows = spark.sql("""
        SELECT TRIM(complaint_type) AS complaint_type, COUNT(*) AS cnt
        FROM bench_parquet
        WHERE complaint_type IS NOT NULL AND TRIM(complaint_type) != ''
        GROUP BY TRIM(complaint_type)
    """).collect()
    return {r["complaint_type"]: int(r["cnt"]) for r in rows}


def run_spark_rdd_parquet(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    df = spark.read.parquet(*paths)
    counts = (
        df.select("complaint_type")
        .rdd
        .map(lambda row: row[0].strip() if row[0] is not None else "")
        .filter(lambda k: k != "")
        .map(lambda k: (k, 1))
        .reduceByKey(lambda a, b: a + b)
        .collect()
    )
    return {str(k): int(v) for k, v in counts}


def run_spark_df_csv(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    df = spark.read.csv(paths, header=False)
    rows = (
        df.select(F.trim(F.col("_c4")).alias("complaint_type"))
        .filter(F.col("complaint_type").isNotNull() & (F.col("complaint_type") != ""))
        .groupBy("complaint_type")
        .count()
        .collect()
    )
    return {r["complaint_type"]: int(r["count"]) for r in rows}


def run_spark_sql_csv(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    df = spark.read.csv(paths, header=False)
    df.createOrReplaceTempView("bench_csv")
    rows = spark.sql("""
        SELECT TRIM(_c4) AS complaint_type, COUNT(*) AS cnt
        FROM bench_csv
        WHERE _c4 IS NOT NULL AND TRIM(_c4) != ''
        GROUP BY TRIM(_c4)
    """).collect()
    return {r["complaint_type"]: int(r["cnt"]) for r in rows}


def _parse_csv_complaint_partition(lines):
    reader = csv.reader(lines)
    for row in reader:
        if len(row) > 4:
            key = row[4].strip()
            if key:
                yield (key, 1)


def run_spark_rdd_csv(spark: SparkSession, paths: list[str]) -> dict[str, int]:
    rdd = spark.sparkContext.textFile(",".join(paths))
    counts = (
        rdd.mapPartitions(_parse_csv_complaint_partition)
        .reduceByKey(lambda a, b: a + b)
        .collect()
    )
    return {str(k): int(v) for k, v in counts}


def time_fn(fn, repeats: int = 3) -> tuple[float, list[float], object]:
    times: list[float] = []
    last_result = None
    for _ in range(repeats):
        t0 = time.perf_counter()
        last_result = fn()
        times.append(round(time.perf_counter() - t0, 4))
    return round(statistics.median(times), 4), times, last_result


def main() -> None:
    ensure_python_env()
    cfg = load_config()
    ensure_bench_csvs()
    mr_truth = load_mapreduce_ground_truth()

    spark_cfg = cfg["spark"]
    spark = (
        SparkSession.builder
        .appName("NYC311_Pulse_Phase3_Benchmark")
        .master(cfg["app"]["master"])
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.executor.memory", spark_cfg["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(spark_cfg["sql_shuffle_partitions"]))
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Warm up Spark JVM & Parquet reader
    _ = spark.read.parquet(str(PARQUET_BASE / "month=1")).select("complaint_type").count()

    records = []
    correctness_checks = {}

    try:
        for n_months in SCALES:
            pq_paths = get_parquet_paths(n_months)
            csv_paths = get_csv_paths(n_months)
            expected_rows = HADOOP_MR_BENCHMARKS[n_months]["rows"]

            print(f"\n=== Benchmarking {n_months} month(s) ({expected_rows:,} rows) ===")

            # 1. Pandas (Parquet)
            med, runs, (res_pd_pq, n_rows) = time_fn(lambda: run_pandas_parquet(pq_paths), repeats=3)
            assert n_rows == expected_rows, f"Row mismatch: {n_rows} != {expected_rows}"
            records.append({"months": n_months, "rows": expected_rows, "engine": "Pandas", "format": "Parquet", "median_s": med, "runs_s": runs})
            print(f"  Pandas (Parquet)        : {med:.3f}s {runs}")

            # 2. Pandas (CSV)
            med, runs, (res_pd_csv, _) = time_fn(lambda: run_pandas_csv(csv_paths), repeats=3)
            records.append({"months": n_months, "rows": expected_rows, "engine": "Pandas", "format": "CSV", "median_s": med, "runs_s": runs})
            print(f"  Pandas (CSV)            : {med:.3f}s {runs}")

            # 3. PySpark DataFrame (Parquet)
            med, runs, res_df_pq = time_fn(lambda: run_spark_df_parquet(spark, pq_paths), repeats=3)
            records.append({"months": n_months, "rows": expected_rows, "engine": "PySpark DataFrame", "format": "Parquet", "median_s": med, "runs_s": runs})
            print(f"  PySpark DataFrame (Pq)  : {med:.3f}s {runs}")

            # 4. PySpark DataFrame (CSV)
            med, runs, res_df_csv = time_fn(lambda: run_spark_df_csv(spark, csv_paths), repeats=3)
            records.append({"months": n_months, "rows": expected_rows, "engine": "PySpark DataFrame", "format": "CSV", "median_s": med, "runs_s": runs})
            print(f"  PySpark DataFrame (CSV) : {med:.3f}s {runs}")

            # 5. Spark SQL (Parquet)
            med, runs, res_sql_pq = time_fn(lambda: run_spark_sql_parquet(spark, pq_paths), repeats=3)
            records.append({"months": n_months, "rows": expected_rows, "engine": "Spark SQL", "format": "Parquet", "median_s": med, "runs_s": runs})
            print(f"  Spark SQL (Parquet)     : {med:.3f}s {runs}")

            # 6. Spark SQL (CSV)
            med, runs, res_sql_csv = time_fn(lambda: run_spark_sql_csv(spark, csv_paths), repeats=3)
            records.append({"months": n_months, "rows": expected_rows, "engine": "Spark SQL", "format": "CSV", "median_s": med, "runs_s": runs})
            print(f"  Spark SQL (CSV)         : {med:.3f}s {runs}")

            # 7. PySpark RDD (Parquet)
            med, runs, res_rdd_pq = time_fn(lambda: run_spark_rdd_parquet(spark, pq_paths), repeats=2)
            records.append({"months": n_months, "rows": expected_rows, "engine": "PySpark RDD", "format": "Parquet", "median_s": med, "runs_s": runs})
            print(f"  PySpark RDD (Parquet)   : {med:.3f}s {runs}")

            # 8. PySpark RDD (CSV)
            med, runs, res_rdd_csv = time_fn(lambda: run_spark_rdd_csv(spark, csv_paths), repeats=2)
            records.append({"months": n_months, "rows": expected_rows, "engine": "PySpark RDD", "format": "CSV", "median_s": med, "runs_s": runs})
            print(f"  PySpark RDD (CSV)       : {med:.3f}s {runs}")

            # 9. Hadoop MapReduce (CSV, recorded from Phase 3 MapReduce logs)
            mr_t = HADOOP_MR_BENCHMARKS[n_months]["time_s"]
            records.append({"months": n_months, "rows": expected_rows, "engine": "Hadoop MapReduce", "format": "CSV", "median_s": mr_t, "runs_s": [mr_t]})
            print(f"  Hadoop MapReduce (CSV)  : {mr_t:.3f}s (from HDFS logs)")

            # Full 12-month correctness check against Hadoop MapReduce ground truth
            if n_months == 12:
                candidates = {
                    "Pandas (Parquet)": res_pd_pq,
                    "Pandas (CSV)": res_pd_csv,
                    "PySpark DataFrame (Parquet)": res_df_pq,
                    "PySpark DataFrame (CSV)": res_df_csv,
                    "Spark SQL (Parquet)": res_sql_pq,
                    "Spark SQL (CSV)": res_sql_csv,
                    "PySpark RDD (Parquet)": res_rdd_pq,
                    "PySpark RDD (CSV)": res_rdd_csv,
                }
                for name, res in candidates.items():
                    exact_match = (res == mr_truth)
                    correctness_checks[name] = {
                        "exact_match_with_mapreduce": exact_match,
                        "distinct_keys": len(res),
                        "total_emitted": sum(res.values()),
                    }
                    assert exact_match, f"Correctness mismatch for {name}!"
                print("\n[OK] 100% Exact Correctness verified across ALL 8 runs vs Hadoop MapReduce (197 keys, 3,655,717 records).")

    finally:
        spark.stop()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    df_out = pd.DataFrame(records)
    df_out.to_csv(OUT_DIR / "benchmark_results.csv", index=False)
    with open(OUT_DIR / "benchmark_summary.json", "w", encoding="utf-8") as f:
        json.dump(
            {
                "scales": SCALES,
                "records": records,
                "correctness_12m": correctness_checks,
            },
            f,
            indent=2,
        )
    print(f"\nSaved benchmark results to {OUT_DIR / 'benchmark_results.csv'}")


if __name__ == "__main__":
    main()

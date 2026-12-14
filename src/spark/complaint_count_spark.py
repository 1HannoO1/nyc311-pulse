"""
NYC 311 Pulse (2025) — Phase 3: PySpark Distributed Analytics (DataFrame, Spark SQL & RDD).

Implements the same core analytical task as Hadoop MapReduce (`src/mapreduce/`):
    Count the number of 311 service requests per `complaint_type` across the 2025 dataset
    (skipping null/empty `complaint_type` values, keeping exact letter case).

Also demonstrates distributed DataFrame / Spark SQL transformations and aggregations
(borough breakdown and agency resolution-time metrics) on the cleaned Parquet dataset.

Usage:
    python src/spark/complaint_count_spark.py --config config/spark_config.yaml --mode local
    python src/spark/complaint_count_spark.py --config config/spark_config.yaml --mode hdfs
"""

import argparse
import os
import sys
import time
from pathlib import Path
import yaml
from pyspark.sql import DataFrame, SparkSession, functions as F


def ensure_python_env() -> None:
    """Ensure Spark workers use the current Python interpreter (critical on Windows)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def load_config(config_path: str) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_spark_session(cfg: dict, use_hdfs: bool, app_suffix: str = "Phase3_Analytics") -> SparkSession:
    spark_cfg = cfg["spark"]
    builder = (
        SparkSession.builder
        .appName(f"NYC311_Pulse_{app_suffix}")
        .master(cfg["app"]["master"])
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.executor.memory", spark_cfg["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(spark_cfg["sql_shuffle_partitions"]))
        .config("spark.sql.parquet.compression.codec", spark_cfg["sql_parquet_compression_codec"])
    )
    if use_hdfs:
        builder = builder.config("spark.hadoop.fs.defaultFS", cfg["hdfs"]["default_fs"])
    else:
        builder = builder.config("spark.hadoop.fs.defaultFS", "file:///")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(cfg["app"].get("log_level", "WARN"))
    return spark


def count_with_dataframe(df: DataFrame) -> list[tuple[str, int]]:
    """Count service requests per complaint_type using the PySpark DataFrame API."""
    agg_df = (
        df.select(F.trim(F.col("complaint_type")).alias("complaint_type"))
        .filter(F.col("complaint_type").isNotNull() & (F.col("complaint_type") != ""))
        .groupBy("complaint_type")
        .agg(F.count("*").alias("count"))
        .orderBy(F.asc("complaint_type"))
    )
    return [(row["complaint_type"], int(row["count"])) for row in agg_df.collect()]


def count_with_spark_sql(spark: SparkSession, df: DataFrame, view_name: str = "nyc311_cleaned") -> list[tuple[str, int]]:
    """Count service requests per complaint_type using Spark SQL."""
    df.createOrReplaceTempView(view_name)
    sql_df = spark.sql(f"""
        SELECT
            TRIM(complaint_type) AS complaint_type,
            COUNT(*) AS count
        FROM {view_name}
        WHERE complaint_type IS NOT NULL
          AND TRIM(complaint_type) != ''
        GROUP BY TRIM(complaint_type)
        ORDER BY complaint_type ASC
    """)
    return [(row["complaint_type"], int(row["count"])) for row in sql_df.collect()]


def count_with_rdd(df: DataFrame) -> list[tuple[str, int]]:
    """Count service requests per complaint_type using the PySpark RDD API (map + reduceByKey)."""
    counts = (
        df.select("complaint_type")
        .rdd
        .map(lambda row: row[0].strip() if row[0] is not None else "")
        .filter(lambda key: key != "")
        .map(lambda key: (key, 1))
        .reduceByKey(lambda a, b: a + b)
        .sortByKey(ascending=True)
        .collect()
    )
    return [(k, int(v)) for k, v in counts]


def write_tsv_results(results: list[tuple[str, int]], out_path: Path) -> None:
    """Write '<complaint_type>\\t<count>' sorted by key, matching Hadoop MapReduce output format."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        for key, count in results:
            f.write(f"{key}\t{count}\n")


def run_extended_aggregations(spark: SparkSession, df: DataFrame, out_dir: Path) -> None:
    """Demonstrate distributed DataFrame & Spark SQL transformations and aggregations."""
    df.createOrReplaceTempView("nyc311_cleaned")

    # 1. Borough-level volume and average resolution time (hours) for valid closed tickets
    borough_stats = (
        df.filter(F.col("borough").isNotNull())
        .withColumn(
            "resolution_hours",
            F.when(
                F.col("closed_date").isNotNull() & F.col("created_date").isNotNull(),
                (F.unix_timestamp("closed_date") - F.unix_timestamp("created_date")) / 3600.0,
            ),
        )
        .groupBy("borough")
        .agg(
            F.count("*").alias("total_requests"),
            F.count("resolution_hours").alias("closed_requests"),
            F.round(F.avg("resolution_hours"), 2).alias("avg_resolution_hours"),
            F.round(F.expr("percentile_approx(resolution_hours, 0.5)"), 2).alias("median_resolution_hours"),
        )
        .orderBy(F.desc("total_requests"))
    )

    # 2. Top 10 Agencies by volume with open-ticket rate (Spark SQL)
    agency_stats = spark.sql("""
        SELECT
            agency,
            COUNT(*) AS total_requests,
            SUM(CASE WHEN status = 'Closed' THEN 1 ELSE 0 END) AS closed_count,
            ROUND(100.0 * SUM(CASE WHEN status = 'Closed' THEN 1 ELSE 0 END) / COUNT(*), 2) AS closed_pct
        FROM nyc311_cleaned
        WHERE agency IS NOT NULL
        GROUP BY agency
        ORDER BY total_requests DESC
        LIMIT 10
    """)

    out_dir.mkdir(parents=True, exist_ok=True)
    import pandas as pd
    pd.DataFrame([r.asDict() for r in borough_stats.collect()]).to_csv(
        out_dir / "borough_summary.csv", index=False
    )
    pd.DataFrame([r.asDict() for r in agency_stats.collect()]).to_csv(
        out_dir / "top_agencies_summary.csv", index=False
    )

    print("\n--- Borough Summary (DataFrame Transformations & Aggregations) ---")
    borough_stats.show(truncate=False)
    print("--- Top 10 Agencies (Spark SQL) ---")
    agency_stats.show(truncate=False)


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC 311 Pulse Phase 3 PySpark Analytics")
    parser.add_argument("--config", default="config/spark_config.yaml", help="Path to spark_config.yaml")
    parser.add_argument("--mode", choices=["local", "hdfs"], default="local", help="Input storage mode")
    parser.add_argument("--out-dir", default="src/spark/results", help="Directory for output files")
    args = parser.parse_args()

    ensure_python_env()
    cfg = load_config(args.config)
    use_hdfs = args.mode == "hdfs"
    input_path = cfg["hdfs"]["cleaned_main_path"] if use_hdfs else cfg["local"]["cleaned_main_path"]
    out_dir = Path(args.out_dir)

    spark = build_spark_session(cfg, use_hdfs=use_hdfs)
    try:
        print(f"Reading cleaned Parquet dataset from: {input_path}")
        df = spark.read.parquet(input_path)

        t0 = time.perf_counter()
        df_results = count_with_dataframe(df)
        t_df = time.perf_counter() - t0
        write_tsv_results(df_results, out_dir / "complaint_count_df.txt")

        t0 = time.perf_counter()
        sql_results = count_with_spark_sql(spark, df)
        t_sql = time.perf_counter() - t0
        write_tsv_results(sql_results, out_dir / "complaint_count_sql.txt")

        t0 = time.perf_counter()
        rdd_results = count_with_rdd(df)
        t_rdd = time.perf_counter() - t0
        write_tsv_results(rdd_results, out_dir / "complaint_count_rdd.txt")

        assert df_results == sql_results == rdd_results, "Mismatch between DataFrame, Spark SQL, and RDD results!"

        total_emitted = sum(c for _, c in df_results)
        print(f"\n[OK] All 3 PySpark implementations agree: {len(df_results)} distinct complaint types, {total_emitted:,} records.")
        print(f"Timings (Parquet): DataFrame={t_df:.3f}s | Spark SQL={t_sql:.3f}s | RDD={t_rdd:.3f}s")

        run_extended_aggregations(spark, df, out_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""
NYC 311 Pulse — Spark Structured Streaming Consumer (12-Hour Schedule + Checkpointing).

Consumes JSON service requests from Kafka (`nyc311_dec`), cleans live uncleaned fields
(same rules as Task 2: hidden missing -> NULL, timestamp parsing, closed_date < created_date
fix, NYC coordinate bounds), persists cleaned Parquet records + borough/complaint/time-window
aggregations to HDFS (or local disk), and maintains a fault-tolerant Spark checkpoint so
every 12-hour run resumes from the exact last committed Kafka offset.

Execution Modes:
1. Continuous 12-hour trigger (default):
   Spark runs immediately for pending offsets, commits checkpoint, then wakes up every 12 hours:
       spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
           src/streaming/spark_consumer.py --storage hdfs --mode continuous --interval-hours 12

2. Available-Now batch trigger (for Windows Task Scheduler / cron every 12 hours):
   Processes all unread Kafka messages since the last checkpoint, writes Parquet, commits
   checkpoint, and exits cleanly:
       spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
           src/streaming/spark_consumer.py --storage hdfs --mode available-now
"""

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import pyspark
import yaml
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def ensure_windows_hadoop_home() -> None:
    """Auto-configure HADOOP_HOME on Windows when Hadoop is installed locally."""
    if os.name != "nt" or os.environ.get("HADOOP_HOME"):
        return
    for candidate in (Path(r"C:\hadoop-3.3.6"), Path(r"C:\hadoop")):
        if (candidate / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(candidate)
            os.environ["PATH"] = str(candidate / "bin") + os.pathsep + os.environ.get("PATH", "")
            return


def resolve_kafka_package(configured_pkg: str | None) -> str:
    """Match spark-sql-kafka artifact Scala & Spark version to installed pyspark."""
    if configured_pkg and configured_pkg.lower() != "auto":
        return configured_pkg
    ver = pyspark.__version__
    major = int(ver.split(".")[0])
    scala_ver = "2.13" if major >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala_ver}:{ver}"


STREAM_SCHEMA = StructType(
    [
        StructField("unique_key", StringType(), True),
        StructField("created_date", StringType(), True),
        StructField("closed_date", StringType(), True),
        StructField("agency", StringType(), True),
        StructField("agency_name", StringType(), True),
        StructField("complaint_type", StringType(), True),
        StructField("descriptor", StringType(), True),
        StructField("location_type", StringType(), True),
        StructField("incident_zip", StringType(), True),
        StructField("incident_address", StringType(), True),
        StructField("city", StringType(), True),
        StructField("status", StringType(), True),
        StructField("borough", StringType(), True),
        StructField("open_data_channel_type", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
    ]
)

STRING_CLEAN_COLS = [
    "unique_key", "agency", "agency_name", "complaint_type", "descriptor",
    "location_type", "incident_zip", "incident_address", "city", "status",
    "borough", "open_data_channel_type",
]


def load_config(config_path: str) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_spark_session(cfg: dict, storage: str) -> SparkSession:
    ensure_windows_hadoop_home()
    spark_cfg = cfg["spark"]
    stream_cfg = cfg["streaming"]
    kafka_pkg = resolve_kafka_package(stream_cfg.get("spark_kafka_package"))

    builder = (
        SparkSession.builder
        .appName("NYC311_Streaming_Consumer_12h")
        .master(cfg["app"]["master"])
        .config("spark.driver.host", spark_cfg.get("driver_host", "127.0.0.1"))
        .config("spark.driver.bindAddress", spark_cfg.get("driver_bind_address", "127.0.0.1"))
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.sql.shuffle.partitions", str(spark_cfg["sql_shuffle_partitions"]))
        .config("spark.sql.parquet.compression.codec", spark_cfg["sql_parquet_compression_codec"])
        .config("spark.sql.legacy.timeParserPolicy", spark_cfg["sql_legacy_timeParserPolicy"])
        .config("spark.jars.packages", kafka_pkg)
    )
    if storage == "hdfs":
        builder = builder.config("spark.hadoop.fs.defaultFS", cfg["hdfs"]["default_fs"])

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(cfg["app"].get("log_level", "WARN"))
    return spark


def clean_streaming_df(raw_df: DataFrame, cfg: dict) -> DataFrame:
    """Parse Kafka JSON payloads and apply Task 2 cleaning rules."""
    tokens = [t.lower() for t in cfg["cleaning"]["missing_tokens"]]
    bounds = cfg["cleaning"]["coordinate_bounds"]

    parsed = (
        raw_df.select(
            F.from_json(F.col("value").cast("string"), STREAM_SCHEMA).alias("data"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("data.*", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .filter(F.col("unique_key").isNotNull())
    )

    df = parsed
    for c in STRING_CLEAN_COLS:
        norm = F.lower(F.trim(F.col(c)))
        df = df.withColumn(
            c,
            F.when(F.col(c).isNull() | norm.isin(tokens), F.lit(None).cast("string"))
             .otherwise(F.trim(F.col(c))),
        )

    df = (
        df.withColumn("created_date", F.to_timestamp(F.col("created_date")))
          .withColumn("closed_date", F.to_timestamp(F.col("closed_date")))
          .withColumn(
              "closed_date",
              F.when(
                  F.col("closed_date").isNotNull()
                  & F.col("created_date").isNotNull()
                  & (F.col("closed_date") < F.col("created_date")),
                  F.lit(None).cast("timestamp"),
              ).otherwise(F.col("closed_date")),
          )
          .withColumn(
              "latitude",
              F.when(
                  F.col("latitude").between(bounds["latitude_min"], bounds["latitude_max"]),
                  F.col("latitude"),
              ).otherwise(F.lit(None).cast("double")),
          )
          .withColumn(
              "longitude",
              F.when(
                  F.col("longitude").between(bounds["longitude_min"], bounds["longitude_max"]),
                  F.col("longitude"),
              ).otherwise(F.lit(None).cast("double")),
          )
          .withColumn("year", F.year(F.col("created_date")))
          .withColumn("month", F.month(F.col("created_date")))
          .withColumn("ingest_date", F.current_date())
    )
    return df


def make_batch_writer(output_base: str, show_live: bool = False):
    """
    Create a foreachBatch handler that writes:
    1. Cleaned streaming events partitioned by (year, month, ingest_date)
    2. Hourly time-window x borough aggregations
    3. Borough x agency x complaint_type aggregations
    """
    base = output_base.rstrip("/")
    cleaned_path = f"{base}/raw_cleaned"
    borough_window_path = f"{base}/aggregations/by_borough_window"
    complaint_agg_path = f"{base}/aggregations/by_complaint_type"

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        dedup_df = batch_df.dropDuplicates(["unique_key"]).cache()
        try:
            row_count = dedup_df.count()
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            if row_count == 0:
                print(f"[{ts}] Batch {batch_id}: 0 new messages — skipping write.")
                return

            print(f"[{ts}] Batch {batch_id}: processing {row_count:,} cleaned messages...")

            if show_live:
                print(f"\n--- Live Incoming Sample (Batch {batch_id}) ---")
                dedup_df.select(
                    "unique_key", "created_date", "agency", "borough", "complaint_type", "status"
                ).show(10, truncate=False)

            # 1. Append cleaned streaming events as partitioned Snappy Parquet
            (
                dedup_df.write
                .mode("append")
                .partitionBy("year", "month", "ingest_date")
                .parquet(cleaned_path)
            )

            # 2. Time-window (1-hour) x Borough aggregations
            borough_window_df = (
                dedup_df
                .filter(F.col("created_date").isNotNull())
                .groupBy(
                    F.window(F.col("created_date"), "1 hour").alias("time_window"),
                    F.coalesce(F.col("borough"), F.lit("UNKNOWN")).alias("borough"),
                )
                .agg(F.count("*").alias("complaint_count"))
                .select(
                    F.col("time_window.start").alias("window_start"),
                    F.col("time_window.end").alias("window_end"),
                    F.col("borough"),
                    F.col("complaint_count"),
                    F.lit(batch_id).alias("batch_id"),
                    F.current_timestamp().alias("processed_at"),
                )
            )
            borough_window_df.write.mode("append").parquet(borough_window_path)

            # 3. Borough x Agency x Complaint Type aggregations
            complaint_agg_df = (
                dedup_df
                .groupBy(
                    F.coalesce(F.col("borough"), F.lit("UNKNOWN")).alias("borough"),
                    F.coalesce(F.col("agency"), F.lit("UNKNOWN")).alias("agency"),
                    F.coalesce(F.col("complaint_type"), F.lit("UNKNOWN")).alias("complaint_type"),
                )
                .agg(F.count("*").alias("complaint_count"))
                .withColumn("batch_id", F.lit(batch_id))
                .withColumn("processed_at", F.current_timestamp())
            )
            complaint_agg_df.write.mode("append").parquet(complaint_agg_path)

            if show_live:
                print(f"--- Live Borough Summary (Batch {batch_id}) ---")
                (
                    dedup_df.groupBy(F.coalesce(F.col("borough"), F.lit("UNKNOWN")).alias("borough"))
                    .agg(F.count("*").alias("complaints"))
                    .orderBy(F.desc("complaints"))
                    .show(10, truncate=False)
                )
                print(f"--- Live Top 5 Complaint Types (Batch {batch_id}) ---")
                (
                    dedup_df.groupBy(F.coalesce(F.col("complaint_type"), F.lit("UNKNOWN")).alias("complaint_type"))
                    .agg(F.count("*").alias("complaints"))
                    .orderBy(F.desc("complaints"))
                    .show(5, truncate=False)
                )

            print(
                f"[{ts}] Batch {batch_id} saved successfully -> "
                f"events: {cleaned_path} | aggs: {base}/aggregations/"
            )
        finally:
            dedup_df.unpersist()

    return write_batch


def parse_args():
    parser = argparse.ArgumentParser(description="NYC 311 Spark Structured Streaming Consumer (12h + Checkpoint)")
    parser.add_argument("--config", default="config/spark_config.yaml", help="Path to spark_config.yaml")
    parser.add_argument("--storage", choices=("hdfs", "local"), default="hdfs", help="Write Parquet & checkpoint to HDFS or local disk")
    parser.add_argument(
        "--mode",
        choices=("continuous", "available-now"),
        default="continuous",
        help="'continuous' triggers every --interval-hours (default 12h); 'available-now' drains new offsets once and exits",
    )
    parser.add_argument("--interval-hours", type=int, default=None, help="Trigger interval in hours (default from config: 12)")
    parser.add_argument("--interval-seconds", type=int, default=None, help="Optional trigger interval in seconds (for live demos, overrides --interval-hours)")
    parser.add_argument("--bootstrap-servers", default=None, help="Override Kafka bootstrap servers")
    parser.add_argument("--topic", default=None, help="Override Kafka topic name")
    parser.add_argument("--show-live", action="store_true", help="Print incoming rows & live summary tables to terminal")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = load_config(args.config)
    stream_cfg = cfg["streaming"]
    storage_cfg = stream_cfg[args.storage]

    bootstrap = args.bootstrap_servers or stream_cfg["kafka_bootstrap_servers"]
    topic = args.topic or stream_cfg["kafka_topic"]
    interval_hours = args.interval_hours if args.interval_hours is not None else int(stream_cfg["trigger_interval_hours"])
    checkpoint_path = storage_cfg["checkpoint_path"]
    output_base = storage_cfg["output_base_path"]

    spark = build_spark_session(cfg, storage=args.storage)

    if args.interval_seconds is not None:
        trigger_str = f"{args.interval_seconds} seconds"
    else:
        trigger_str = f"{interval_hours} hours"

    print("=" * 72)
    print("NYC 311 Spark Structured Streaming Consumer")
    print(f"  Kafka       : {bootstrap} | topic={topic}")
    print(f"  Storage     : {args.storage.upper()} ({output_base})")
    print(f"  Checkpoint  : {checkpoint_path}")
    print(f"  Trigger Mode: {args.mode}" + (f" (every {trigger_str})" if args.mode == "continuous" else " (one-shot drain)"))
    print("=" * 72)

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", stream_cfg.get("starting_offsets", "earliest"))
        .option("failOnDataLoss", "false")
        .load()
    )

    cleaned_stream = clean_streaming_df(kafka_stream, cfg)

    writer = (
        cleaned_stream.writeStream
        .foreachBatch(make_batch_writer(output_base, show_live=args.show_live))
        .option("checkpointLocation", checkpoint_path)
    )

    if args.mode == "available-now":
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=trigger_str).start()

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nStopping streaming consumer cleanly...")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

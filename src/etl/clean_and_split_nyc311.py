"""
NYC 311 Pulse (2025) — PySpark Cleaning, Domain Separation & Parquet ETL Pipeline.

Reads the raw 2025 CSV from HDFS (`hdfs://localhost:9000/nyc311/raw/nyc311_2025.csv`),
performs data quality checks and hidden-missing normalization, separates all 10 sparse
domain-specific columns into 6 dedicated clean Parquet datasets BEFORE dropping them
from the main dataset, enforces explicit schemas/types/bounds, and writes Snappy-compressed
Parquet outputs to HDFS (`/nyc311/processed/`).

Usage:
    python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode hdfs
    python src/etl/clean_and_split_nyc311.py --config config/spark_config.yaml --mode local
"""

import argparse
import os
from pathlib import Path
import yaml
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


def ensure_windows_hadoop_home() -> None:
    if os.name != "nt" or os.environ.get("HADOOP_HOME"):
        return
    for candidate in (Path(r"C:\hadoop-3.3.6"), Path(r"C:\hadoop")):
        if (candidate / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(candidate)
            os.environ["PATH"] = str(candidate / "bin") + os.pathsep + os.environ.get("PATH", "")
            return


RAW_COLUMNS = [
    "unique_key", "created_date", "closed_date", "agency", "agency_name",
    "complaint_type", "descriptor", "descriptor_2", "location_type",
    "incident_zip", "incident_address", "street_name", "cross_street_1",
    "cross_street_2", "intersection_street_1", "intersection_street_2",
    "address_type", "city", "landmark", "facility_type", "status", "due_date",
    "resolution_description", "resolution_action_updated_date",
    "community_board", "council_district", "police_precinct", "bbl", "borough",
    "x_coordinate_state_plane", "y_coordinate_state_plane",
    "open_data_channel_type", "park_facility_name", "park_borough",
    "vehicle_type", "taxi_company_borough", "taxi_pick_up_location",
    "bridge_highway_name", "bridge_highway_direction", "road_ramp",
    "bridge_highway_segment", "latitude", "longitude", "location",
]

CORE_COLUMNS = [
    "unique_key", "created_date", "closed_date", "resolution_action_updated_date",
    "agency", "agency_name", "complaint_type", "descriptor", "descriptor_2",
    "location_type", "incident_zip", "incident_address", "street_name", "city",
    "status", "resolution_description", "community_board", "council_district",
    "police_precinct", "bbl", "borough", "open_data_channel_type",
    "latitude", "longitude",
]

SPARSE_DOMAIN_COLUMNS = [
    "taxi_company_borough",
    "taxi_pick_up_location",
    "vehicle_type",
    "bridge_highway_name",
    "bridge_highway_direction",
    "bridge_highway_segment",
    "road_ramp",
    "park_facility_name",
    "facility_type",
    "due_date",
]

REDUNDANT_COLUMNS = [
    "park_borough",
    "location",
    "x_coordinate_state_plane",
    "y_coordinate_state_plane",
    "landmark",
    "cross_street_1",
    "cross_street_2",
    "intersection_street_1",
    "intersection_street_2",
    "address_type",
]


def load_config(config_path: str) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_spark_session(cfg: dict, use_hdfs: bool) -> SparkSession:
    ensure_windows_hadoop_home()
    spark_cfg = cfg["spark"]
    builder = (
        SparkSession.builder
        .appName(cfg["app"]["name"])
        .master(cfg["app"]["master"])
        .config("spark.driver.host", spark_cfg.get("driver_host", "127.0.0.1"))
        .config("spark.driver.bindAddress", spark_cfg.get("driver_bind_address", "127.0.0.1"))
        .config("spark.driver.memory", spark_cfg["driver_memory"])
        .config("spark.executor.memory", spark_cfg["executor_memory"])
        .config("spark.sql.shuffle.partitions", str(spark_cfg["sql_shuffle_partitions"]))
        .config("spark.sql.parquet.compression.codec", spark_cfg["sql_parquet_compression_codec"])
        .config("spark.sql.sources.partitionOverwriteMode", spark_cfg["sql_sources_partitionOverwriteMode"])
        .config("spark.sql.legacy.timeParserPolicy", spark_cfg["sql_legacy_timeParserPolicy"])
    )
    if use_hdfs:
        builder = builder.config("spark.hadoop.fs.defaultFS", cfg["hdfs"]["default_fs"])
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(cfg["app"].get("log_level", "WARN"))
    return spark


def normalize_hidden_missing(df: DataFrame, missing_tokens: list[str]) -> DataFrame:
    """Convert empty strings and placeholder tokens ('Unspecified', 'N/A', etc.) to NULL and trim."""
    tokens_lower = [t.lower() for t in missing_tokens]
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            c = field.name
            norm = F.lower(F.trim(F.col(c)))
            df = df.withColumn(
                c,
                F.when(F.col(c).isNull() | norm.isin(tokens_lower), F.lit(None).cast("string"))
                 .otherwise(F.trim(F.col(c))),
            )
    return df


def enforce_types_and_validate(df: DataFrame, bounds: dict) -> DataFrame:
    """Parse timestamps, fix closed_date < created_date, validate NYC coordinates, and cast numeric/ID types."""
    for date_col in ("created_date", "closed_date", "resolution_action_updated_date", "due_date"):
        if date_col in df.columns:
            df = df.withColumn(date_col, F.to_timestamp(F.col(date_col)))

    # Fix impossible date order: closed_date < created_date -> NULL
    df = df.withColumn(
        "closed_date",
        F.when(
            F.col("closed_date").isNotNull()
            & F.col("created_date").isNotNull()
            & (F.col("closed_date") < F.col("created_date")),
            F.lit(None).cast("timestamp"),
        ).otherwise(F.col("closed_date")),
    )

    # Coordinate bounds validation (NYC bounding box)
    df = (
        df.withColumn("latitude", F.col("latitude").cast("double"))
          .withColumn("longitude", F.col("longitude").cast("double"))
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
    )

    # Numeric & identifier typing
    df = (
        df.withColumn("council_district", F.col("council_district").cast("int"))
          .withColumn(
              "police_precinct",
              F.regexp_extract(F.col("police_precinct").cast("string"), r"(\d+)", 1).cast("int"),
          )
          .withColumn("unique_key", F.col("unique_key").cast("string"))
          .withColumn("incident_zip", F.col("incident_zip").cast("string"))
          .withColumn("bbl", F.col("bbl").cast("string"))
          .withColumn("year", F.year(F.col("created_date")))
          .withColumn("month", F.month(F.col("created_date")))
    )
    return df


def extract_and_save_domains(df_full: DataFrame, domains_base_path: str) -> dict[str, int]:
    """
    Separate all 10 sparse domain-specific columns into 6 clean Parquet datasets
    BEFORE dropping those columns from the main dataset.
    """
    domain_specs = {
        "taxi_complaints": (
            F.col("taxi_company_borough").isNotNull()
            | F.col("taxi_pick_up_location").isNotNull()
            | (F.col("agency") == "TLC"),
            ["taxi_company_borough", "taxi_pick_up_location", "vehicle_type"],
        ),
        "bridge_highway_complaints": (
            F.col("bridge_highway_name").isNotNull()
            | F.col("bridge_highway_direction").isNotNull()
            | F.col("bridge_highway_segment").isNotNull()
            | F.col("road_ramp").isNotNull(),
            ["bridge_highway_name", "bridge_highway_direction", "bridge_highway_segment", "road_ramp"],
        ),
        "park_facility_complaints": (
            F.col("park_facility_name").isNotNull(),
            ["park_facility_name"],
        ),
        "vehicle_complaints": (
            F.col("vehicle_type").isNotNull(),
            ["vehicle_type"],
        ),
        "dsny_derelict_vehicles": (
            F.col("facility_type").isNotNull(),
            ["facility_type"],
        ),
        "dsny_graffiti_sla": (
            F.col("due_date").isNotNull(),
            ["due_date"],
        ),
    }

    counts = {}
    for domain_name, (condition, extra_cols) in domain_specs.items():
        domain_df = df_full.filter(condition).select(*(CORE_COLUMNS + extra_cols + ["year", "month"]))
        row_count = domain_df.count()
        counts[domain_name] = row_count
        out_path = f"{domains_base_path.rstrip('/')}/{domain_name}"
        domain_df.coalesce(1).write.mode("overwrite").parquet(out_path)
        print(f"[Domain] {domain_name}: {row_count:,} rows -> {out_path}")
    return counts


def run_pipeline(config_path: str, mode: str) -> None:
    cfg = load_config(config_path)
    use_hdfs = mode == "hdfs"
    paths = cfg["hdfs"] if use_hdfs else cfg["local"]

    spark = build_spark_session(cfg, use_hdfs=use_hdfs)
    try:
        raw_schema = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])
        df = (
            spark.read
            .option("header", "true")
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .schema(raw_schema)
            .csv(paths["raw_csv_path"])
        )

        total_rows = df.count()
        print(f"Loaded raw dataset: {total_rows:,} rows, {len(df.columns)} columns from {paths['raw_csv_path']}")

        # Step 1: Normalize hidden missing values across all string columns
        df = normalize_hidden_missing(df, cfg["cleaning"]["missing_tokens"])

        # Step 2: Enforce timestamps, date-order fix, coordinate bounds, numeric/ID types
        df_typed = enforce_types_and_validate(df, cfg["cleaning"]["coordinate_bounds"]).cache()

        # Step 3: Extract & save the 6 domain-specific datasets BEFORE dropping sparse columns
        extract_and_save_domains(df_typed, paths["domains_base_path"])

        # Step 4: Drop sparse domain columns + redundant columns to build the 24-column main cleaned dataset
        df_main = df_typed.drop(*(SPARSE_DOMAIN_COLUMNS + REDUNDANT_COLUMNS))
        df_main = df_main.select(*(CORE_COLUMNS + cfg["cleaning"]["partition_columns"]))

        # Step 5: Write partitioned Snappy Parquet for main cleaned dataset
        (
            df_main.write
            .mode("overwrite")
            .partitionBy(*cfg["cleaning"]["partition_columns"])
            .parquet(paths["cleaned_main_path"])
        )
        print(f"[Main] nyc311_2025_cleaned: {df_main.count():,} rows -> {paths['cleaned_main_path']}")
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC 311 Pulse Cleaning & Domain Split Spark ETL")
    parser.add_argument("--config", default="config/spark_config.yaml", help="Path to Spark/HDFS YAML config")
    parser.add_argument("--mode", choices=("hdfs", "local"), default="hdfs", help="Read/write against HDFS or local disk")
    args = parser.parse_args()
    run_pipeline(args.config, args.mode)


if __name__ == "__main__":
    main()

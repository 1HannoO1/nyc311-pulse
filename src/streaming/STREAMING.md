# Task 6 — Streaming Pipeline (Kafka + Spark Structured Streaming)

## Architecture

```text
[NYC Open Data API]  ──► src/streaming/live_producer.py ──┐
                                                          ├──► Kafka Topic (`nyc311_dec`)
[Cleaned Parquet]    ──► src/streaming/producer.py      ──┘              │
                                                                         ▼ (Every 12 hours + Spark Checkpoint)
                                                      src/streaming/spark_consumer.py
                                                                         │
                                  ┌──────────────────────────────────────┴──────────────────────────────────────┐
                                  ▼                                                                             ▼
               HDFS /nyc311/streaming/raw_cleaned/                                    HDFS /nyc311/streaming/aggregations/
               (Cleaned Parquet partitioned by year/month/ingest_date)                ├── by_borough_window/   (1-hour windows × borough)
                                                                                      └── by_complaint_type/   (borough × agency × complaint)
```

---

## Setup (Windows, Java 8)
- **Stack:** Hadoop 3.3.6, Spark 3.5.x, Kafka 3.7.0 (Scala 2.13), Python 3.11
- **Install Python dependencies:** `pip install -r requirements.txt` (includes `confluent-kafka`, `pyspark`, `pyarrow`, `tzdata`)
- **Kafka broker config:** Use `src/streaming/kafka_server.properties` (`listeners/advertised.listeners = localhost:9092`, `log.dirs=C:/kafka-data/kafka-logs` — adjust drive if needed)
- **Windows Kafka heap:** `set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G`

---

## Run Order

### 1. Start ZooKeeper & Kafka Broker
```bat
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
bin\windows\kafka-server-start.bat src\streaming\kafka_server.properties
```

### 2. Create Kafka Topic
```bat
bin\windows\kafka-topics.bat --create --if-not-exists --topic nyc311_dec --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Run a Producer (Pick One)
- **Live NYC Open Data API -> Kafka** (composite keyset pagination, batched SQLite WAL dedup, atomic NYC-timezone checkpoint, 2-day late-arrival lookback):
  ```bat
  python src\streaming\live_producer.py --start-date 2026-12-01T00:00:00 --poll-interval 60
  ```
  *(Pass `--once` to run a single catch-up pass and exit.)*

- **Cleaned Parquet Replay -> Kafka** (streams Task 2 cleaned Parquet in Arrow record batches with resumable atomic checkpoint):
  ```bat
  python src\streaming\producer.py --limit 50000 --rate 5000
  ```

### 4. Run the 12-Hour Spark Structured Streaming Consumer (with Checkpoint)
- **Option A — Continuous 12-hour Trigger (keeps Spark running, wakes every 12 hours):**
  ```bat
  python src\streaming\spark_consumer.py --storage hdfs --mode continuous --interval-hours 12
  ```
- **Option B — One-Shot Drain (`available-now`) + Windows 12-Hour Scheduled Task:**
  Run once manually:
  ```bat
  python src\streaming\spark_consumer.py --storage hdfs --mode available-now
  ```
  Or register a Windows Task Scheduler job that runs every 12 hours automatically:
  ```powershell
  .\infra\streaming\schedule_consumer_12h.ps1 -Storage hdfs
  ```
- *(Pass `--storage local` instead of `--storage hdfs` to store Parquet & checkpoints locally under `data/processed/streaming` and `data/streaming_state/checkpoints`.)*

---

## Topic Schema (`nyc311_dec`)
- **Format:** JSON, Kafka message key = `unique_key`
- **16 Fields:** `unique_key`, `created_date`, `closed_date`, `agency`, `agency_name`, `complaint_type`, `descriptor`, `location_type`, `incident_zip`, `incident_address`, `city`, `status`, `borough`, `open_data_channel_type`, `latitude`, `longitude`.

---

## Checkpointing & Fault Tolerance
- **Live Producer Checkpoint:** `data/streaming_state/live_checkpoint.json` + `data/streaming_state/sent_keys.db` (SQLite WAL). Keys are only committed after Kafka confirms zero delivery failures. On restart after downtime, the producer resumes from `last_successful_poll - 2 days` so no days or late records are ever missed.
- **Parquet Replay Checkpoint:** `data/streaming_state/replay_checkpoint.json` tracks the exact last confirmed row index.
- **Spark Consumer Checkpoint:** `hdfs://localhost:9000/nyc311/streaming/checkpoints/nyc311_consumer` (or `data/streaming_state/checkpoints/nyc311_consumer` in local mode). Spark persists exact committed Kafka partition offsets so each 12-hour batch processes only new messages—no duplicates and no lost records across restarts.
- **Live Data Cleaning:** The consumer automatically normalizes hidden nulls (`"Unspecified"`, `"N/A"`, etc. -> `NULL`), fixes `closed_date < created_date`, validates NYC coordinates (`[40.4, 41.0]`, `[-74.3, -73.6]`), and deduplicates by `unique_key` per batch before saving Parquet.

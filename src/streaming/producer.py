"""
NYC 311 Pulse — Cleaned Parquet Replay -> Kafka Producer (Task 6).

Streams records from the cleaned Task 2 Parquet dataset (`data/processed/nyc311_2025_cleaned`)
into a Kafka topic (`nyc311_dec` by default) to simulate a real-time 311 event stream
without needing external API calls.

Features:
- Uses `confluent_kafka.Producer` directly (fixes missing `kafkaSender` module).
- Streams Parquet in memory-efficient Arrow record batches (never loads 3.66M rows into RAM).
- Batched Kafka flush + delivery confirmation + `BufferError` backpressure handling.
- Atomic checkpoint (`data/streaming_state/replay_checkpoint.json`) so restarting resumes
  from the exact last confirmed row index.

Usage:
    python src/streaming/producer.py
    python src/streaming/producer.py --limit 50000 --rate 5000 --topic nyc311_dec
    python src/streaming/producer.py --reset-checkpoint --limit 10000
"""

import argparse
import json
import math
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from confluent_kafka import Producer


DEFAULT_PARQUET_PATH = os.path.join("data", "processed", "nyc311_2025_cleaned")
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_TOPIC = "nyc311_dec"
DEFAULT_STATE_DIR = os.path.join("data", "streaming_state")
DEFAULT_BATCH_SIZE = 1000

STREAM_COLUMNS = [
    "unique_key", "created_date", "closed_date", "agency", "agency_name",
    "complaint_type", "descriptor", "location_type", "incident_zip",
    "incident_address", "city", "status", "borough",
    "open_data_channel_type", "latitude", "longitude",
]


def serialize_value(val):
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    return val


def load_replay_checkpoint(checkpoint_path: Path) -> int:
    if not checkpoint_path.exists():
        return 0
    with open(checkpoint_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    return int(data.get("rows_sent", 0))


def save_replay_checkpoint(checkpoint_path: Path, rows_sent: int) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = checkpoint_path.with_suffix(".json.tmp")
    payload = {
        "rows_sent": rows_sent,
        "updated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp_path, checkpoint_path)


def create_kafka_producer(bootstrap_servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "broker.address.family": "v4",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "snappy",
            "linger.ms": 50,
            "batch.num.messages": 1000,
        }
    )


def send_batch(producer: Producer, topic: str, rows: list[dict], flush_timeout: float = 60.0) -> int:
    errors: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            errors.append(str(err))

    for rec in rows:
        key = str(rec.get("unique_key") or "").encode("utf-8")
        value = json.dumps(rec, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                producer.produce(topic=topic, key=key, value=value, callback=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)

    remaining = producer.flush(timeout=flush_timeout)
    if remaining > 0:
        raise RuntimeError(f"Kafka flush timed out with {remaining} undelivered messages")
    if errors:
        raise RuntimeError(f"Kafka delivery failed for {len(errors)} messages: {errors[0]}")
    return len(rows)


def parse_args():
    parser = argparse.ArgumentParser(description="NYC 311 Cleaned Parquet -> Kafka Replay Producer")
    parser.add_argument("--parquet-path", default=DEFAULT_PARQUET_PATH, help="Local cleaned Parquet directory")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--rate", type=float, default=0.0, help="Max messages/sec (0 = unlimited)")
    parser.add_argument("--limit", type=int, default=0, help="Max rows to send in this run (0 = all remaining)")
    parser.add_argument("--state-dir", default=DEFAULT_STATE_DIR)
    parser.add_argument("--reset-checkpoint", action="store_true", help="Restart replay from row 0")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    parquet_dir = Path(args.parquet_path)
    if not parquet_dir.exists():
        raise FileNotFoundError(
            f"Parquet path not found: {parquet_dir}. Run Task 2 ETL first or pass --parquet-path."
        )

    checkpoint_path = Path(args.state_dir) / "replay_checkpoint.json"
    if args.reset_checkpoint and checkpoint_path.exists():
        checkpoint_path.unlink()

    start_offset = load_replay_checkpoint(checkpoint_path)
    producer = create_kafka_producer(args.bootstrap_servers)

    dataset = ds.dataset(str(parquet_dir), format="parquet", partitioning="hive")
    available_cols = [c for c in STREAM_COLUMNS if c in dataset.schema.names]
    scanner = dataset.scanner(columns=available_cols, batch_size=args.batch_size)

    print(
        f"NYC 311 Parquet Replay Producer started | source={parquet_dir} | "
        f"topic={args.topic} | resuming_from_row={start_offset:,}"
    )

    seen_rows = 0
    sent_this_run = 0
    total_sent = start_offset

    try:
        for record_batch in scanner.to_batches():
            batch_len = record_batch.num_rows
            if seen_rows + batch_len <= start_offset:
                seen_rows += batch_len
                continue

            slice_start = max(0, start_offset - seen_rows)
            if args.limit > 0:
                remaining_allowed = args.limit - sent_this_run
                if remaining_allowed <= 0:
                    break
                slice_len = min(batch_len - slice_start, remaining_allowed)
            else:
                slice_len = batch_len - slice_start

            sub_batch = record_batch.slice(slice_start, slice_len)
            py_rows = [
                {col: serialize_value(row.get(col)) for col in STREAM_COLUMNS}
                for row in sub_batch.to_pylist()
            ]

            t0 = time.monotonic()
            sent = send_batch(producer, args.topic, py_rows)
            seen_rows += batch_len
            sent_this_run += sent
            total_sent += sent
            save_replay_checkpoint(checkpoint_path, total_sent)

            if sent_this_run % (args.batch_size * 5) == 0 or sent < args.batch_size:
                print(
                    f"[{time.strftime('%H:%M:%S')}] Sent {sent_this_run:,} this run "
                    f"(checkpoint row={total_sent:,})"
                )

            if args.rate > 0:
                expected_sec = sent / args.rate
                elapsed = time.monotonic() - t0
                if expected_sec > elapsed:
                    time.sleep(expected_sec - elapsed)

            if args.limit > 0 and sent_this_run >= args.limit:
                break

        print(f"Replay completed! Sent {sent_this_run:,} messages (total checkpoint={total_sent:,}).")
    except KeyboardInterrupt:
        print(f"\nReplay paused by user at checkpoint row={total_sent:,}.")
    finally:
        producer.flush(30)


if __name__ == "__main__":
    main()

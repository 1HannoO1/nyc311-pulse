"""
NYC 311 Pulse — Live NYC Open Data API -> Kafka Producer (Task 6).

Fixes over earlier versions:
- Uses `confluent_kafka.Producer` directly (no missing external helper module).
- Batched Kafka flush + delivery error verification + batched SQLite WAL commits
  (replaces per-message flush/commit bottleneck).
- Composite keyset pagination (`created_date`, `unique_key`) to eliminate data loss
  when multiple complaints share the exact same timestamp on page boundaries.
- Gap-free atomic checkpointing anchored to NYC local time (`America/New_York`)
  with a configurable lookback window (`--lookback-days`) to capture late-arriving
  records without skipping missed days after downtime.
- Exponential backoff retries on HTTP 429 / 5xx / network timeouts and `BufferError`
  backpressure handling.

Usage:
    python src/streaming/live_producer.py
    python src/streaming/live_producer.py --start-date 2026-12-01T00:00:00 --poll-interval 60
    python src/streaming/live_producer.py --once
"""

import argparse
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import requests
from confluent_kafka import Producer

try:
    from zoneinfo import ZoneInfo
    NYC_TZ = ZoneInfo("America/New_York")
except Exception:
    # Fallback to EST (UTC-5) if tzdata is not installed on Windows
    NYC_TZ = timezone(timedelta(hours=-5))


API_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
DEFAULT_TOPIC = "nyc311_dec"
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_START_DATE = "2026-12-01T00:00:00"
DEFAULT_STATE_DIR = os.path.join("data", "streaming_state")
DEFAULT_POLL_INTERVAL = 60
DEFAULT_LOOKBACK_DAYS = 2
DEFAULT_PAGE_SIZE = 5000
DEFAULT_BATCH_SIZE = 1000

STREAM_COLUMNS = [
    "unique_key", "created_date", "closed_date", "agency", "agency_name",
    "complaint_type", "descriptor", "location_type", "incident_zip",
    "incident_address", "city", "status", "borough",
    "open_data_channel_type", "latitude", "longitude",
]
SELECT_CLAUSE = ",".join(STREAM_COLUMNS)


def nyc_now_naive() -> datetime:
    """Return current New York wall-clock time as naive datetime (matching Socrata floating timestamps)."""
    return datetime.now(NYC_TZ).replace(tzinfo=None)


def to_float(value):
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def normalize_record(row: dict) -> dict:
    """Project to the 16 streaming fields with numeric latitude/longitude."""
    out = {col: row.get(col) for col in STREAM_COLUMNS}
    out["latitude"] = to_float(out.get("latitude"))
    out["longitude"] = to_float(out.get("longitude"))
    return out


# ---------------- ATOMIC CHECKPOINT ----------------

def load_checkpoint(checkpoint_path: Path) -> dict:
    if not checkpoint_path.exists():
        return {"last_successful_poll_nyc": None, "total_sent": 0}
    with open(checkpoint_path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_checkpoint(checkpoint_path: Path, poll_time_nyc: datetime, total_sent: int) -> None:
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = checkpoint_path.with_suffix(".json.tmp")
    payload = {
        "last_successful_poll_nyc": poll_time_nyc.isoformat(timespec="seconds"),
        "updated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "total_sent": total_sent,
    }
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.replace(tmp_path, checkpoint_path)


# ---------------- BATCHED SQLITE DEDUPLICATION ----------------

def setup_database(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sent_complaints (
            unique_key TEXT PRIMARY KEY
        )
        """
    )
    conn.commit()
    return conn


def filter_unsent_keys(conn: sqlite3.Connection, keys: list[str]) -> set[str]:
    """Return subset of `keys` not yet recorded in SQLite (chunked for SQLite parameter limits)."""
    if not keys:
        return set()
    existing: set[str] = set()
    chunk_size = 900
    for i in range(0, len(keys), chunk_size):
        chunk = keys[i : i + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        cur = conn.execute(
            f"SELECT unique_key FROM sent_complaints WHERE unique_key IN ({placeholders})",
            chunk,
        )
        existing.update(row[0] for row in cur.fetchall())
    return {k for k in keys if k not in existing}


def mark_batch_sent(conn: sqlite3.Connection, keys: Iterable[str]) -> None:
    conn.executemany(
        "INSERT OR IGNORE INTO sent_complaints (unique_key) VALUES (?)",
        [(k,) for k in keys],
    )
    conn.commit()


# ---------------- KAFKA PRODUCER ----------------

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


def send_batch_verified(
    producer: Producer,
    topic: str,
    records: list[dict],
    flush_timeout: float = 60.0,
) -> list[str]:
    """Produce a batch of records, flush once, verify zero delivery errors, and return confirmed keys."""
    if not records:
        return []

    delivery_errors: list[str] = []
    confirmed_keys: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            delivery_errors.append(str(err))
        else:
            key = msg.key()
            if key is not None:
                confirmed_keys.append(key.decode("utf-8"))

    for rec in records:
        key_str = str(rec["unique_key"])
        payload = json.dumps(rec, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=key_str.encode("utf-8"),
                    value=payload,
                    callback=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)

    remaining = producer.flush(timeout=flush_timeout)
    if remaining > 0:
        raise RuntimeError(f"Kafka flush timed out with {remaining} undelivered messages")
    if delivery_errors:
        raise RuntimeError(f"Kafka delivery failed for {len(delivery_errors)} messages: {delivery_errors[0]}")

    return confirmed_keys


# ---------------- SOCRATA API FETCHER (KEYSET PAGINATION) ----------------

def fetch_page_with_retry(
    session: requests.Session,
    params: dict,
    max_retries: int = 6,
) -> list[dict]:
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(API_URL, params=params, timeout=60)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, list):
                raise ValueError(f"Unexpected API payload: {str(data)[:200]}")
            return data
        except Exception as exc:
            if attempt == max_retries:
                raise
            wait_sec = min(60, 5 * attempt)
            print(f"[Retry {attempt}/{max_retries}] API error ({exc}) -> waiting {wait_sec}s...")
            time.sleep(wait_sec)
    return []


def fetch_period_keyset(
    session: requests.Session,
    start_iso: str,
    end_iso: str,
    page_size: int,
):
    """
    Yield pages of rows in [start_iso, end_iso) using composite keyset pagination
    on (created_date ASC, unique_key ASC) so rows sharing identical timestamps are never skipped.
    """
    cursor_date = None
    cursor_key = None

    while True:
        if cursor_date is None:
            where = f"created_date >= '{start_iso}' AND created_date < '{end_iso}'"
        else:
            where = (
                f"created_date < '{end_iso}' AND ("
                f"created_date > '{cursor_date}' OR "
                f"(created_date = '{cursor_date}' AND unique_key > '{cursor_key}'))"
            )

        params = {
            "$select": SELECT_CLAUSE,
            "$where": where,
            "$order": "created_date ASC, unique_key ASC",
            "$limit": page_size,
        }
        rows = fetch_page_with_retry(session, params)
        if not rows:
            break

        yield rows

        if len(rows) < page_size:
            break

        last_row = rows[-1]
        cursor_date = last_row["created_date"]
        cursor_key = last_row["unique_key"]


def process_period(
    session: requests.Session,
    producer: Producer,
    conn: sqlite3.Connection,
    topic: str,
    start_iso: str,
    end_iso: str,
    page_size: int,
    batch_size: int,
) -> int:
    sent_in_period = 0

    for page in fetch_period_keyset(session, start_iso, end_iso, page_size):
        valid_rows = [r for r in page if r.get("unique_key")]
        if not valid_rows:
            continue

        keys = [str(r["unique_key"]) for r in valid_rows]
        unsent_keys = filter_unsent_keys(conn, keys)
        if not unsent_keys:
            continue

        new_records = [
            normalize_record(r)
            for r in valid_rows
            if str(r["unique_key"]) in unsent_keys
        ]

        for i in range(0, len(new_records), batch_size):
            batch = new_records[i : i + batch_size]
            confirmed = send_batch_verified(producer, topic, batch)
            mark_batch_sent(conn, confirmed)
            sent_in_period += len(confirmed)

    print(
        f"[{time.strftime('%H:%M:%S')}] Period {start_iso} -> {end_iso} | "
        f"new messages sent: {sent_in_period:,}"
    )
    return sent_in_period


def run_catchup(
    session: requests.Session,
    producer: Producer,
    conn: sqlite3.Connection,
    topic: str,
    start_dt: datetime,
    end_dt: datetime,
    page_size: int,
    batch_size: int,
    checkpoint_path: Path,
    total_sent: int,
) -> int:
    """Process [start_dt, end_dt) one day at a time, saving checkpoint after each completed day."""
    current = start_dt
    while current < end_dt:
        next_day = min(current + timedelta(days=1), end_dt)
        sent = process_period(
            session=session,
            producer=producer,
            conn=conn,
            topic=topic,
            start_iso=current.isoformat(timespec="seconds"),
            end_iso=next_day.isoformat(timespec="seconds"),
            page_size=page_size,
            batch_size=batch_size,
        )
        total_sent += sent
        save_checkpoint(checkpoint_path, next_day, total_sent)
        current = next_day
    return total_sent


def parse_args():
    parser = argparse.ArgumentParser(description="NYC 311 Live API -> Kafka Producer")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", DEFAULT_TOPIC))
    parser.add_argument("--start-date", default=DEFAULT_START_DATE, help="Initial backfill start (NYC time, ISO)")
    parser.add_argument("--poll-interval", type=int, default=DEFAULT_POLL_INTERVAL, help="Polling interval in seconds")
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS, help="Lookback window for late records")
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--state-dir", default=DEFAULT_STATE_DIR, help="Directory for checkpoint.json & sent_keys.db")
    parser.add_argument("--once", action="store_true", help="Run a single catch-up pass and exit")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    state_dir = Path(args.state_dir)
    checkpoint_path = state_dir / "live_checkpoint.json"
    db_path = state_dir / "sent_keys.db"

    start_floor = datetime.fromisoformat(args.start_date)
    checkpoint = load_checkpoint(checkpoint_path)
    total_sent = int(checkpoint.get("total_sent", 0))

    session = requests.Session()
    app_token = os.getenv("NYC_OPEN_DATA_APP_TOKEN", "")
    if app_token:
        session.headers.update({"X-App-Token": app_token})

    producer = create_kafka_producer(args.bootstrap_servers)
    conn = setup_database(db_path)

    print(
        f"NYC 311 Live Kafka Producer started | topic={args.topic} | "
        f"bootstrap={args.bootstrap_servers} | state_dir={state_dir}"
    )

    try:
        while True:
            try:
                now_nyc = nyc_now_naive()
                last_poll_str = load_checkpoint(checkpoint_path).get("last_successful_poll_nyc")
                if last_poll_str:
                    last_poll = datetime.fromisoformat(last_poll_str)
                    # Always step back by lookback_days from last_poll (NOT from now) so downtime never skips days
                    window_start = max(start_floor, last_poll - timedelta(days=args.lookback_days))
                else:
                    window_start = start_floor

                total_sent = run_catchup(
                    session=session,
                    producer=producer,
                    conn=conn,
                    topic=args.topic,
                    start_dt=window_start,
                    end_dt=now_nyc,
                    page_size=args.page_size,
                    batch_size=args.batch_size,
                    checkpoint_path=checkpoint_path,
                    total_sent=total_sent,
                )
            except Exception as err:
                print(f"[{time.strftime('%H:%M:%S')}] Polling cycle error: {err}")

            if args.once:
                print(f"Completed single run (--once). Total messages sent: {total_sent:,}")
                break

            print(f"Waiting {args.poll_interval}s before next poll...")
            time.sleep(args.poll_interval)
    except KeyboardInterrupt:
        print("\nLive producer stopped by user.")
    finally:
        producer.flush(30)
        conn.close()
        session.close()


if __name__ == "__main__":
    main()

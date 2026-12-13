
import requests
import json
import sqlite3
import time

from datetime import datetime, timedelta
from kafkaSender import create_producer, send_complaint


API_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"

START_DATE = "2026-12-01T00:00:00"
POLL_INTERVAL = 60          # Poll every 60 seconds
LOOKBACK_DAYS = 2           # Check the last 2 days for late records
PAGE_SIZE = 50000

CHECKPOINT_FILE = "checkpoint.json"
DATABASE_FILE = "sent_keys.db"


# ---------------- CHECKPOINT ----------------

def load_checkpoint():
    try:
        with open(CHECKPOINT_FILE, "r") as file:
            return json.load(file)
    except FileNotFoundError:
        return {"last_successful_poll": None}


def save_checkpoint():
    with open(CHECKPOINT_FILE, "w") as file:
        json.dump(
            {"last_successful_poll": datetime.now().isoformat()},
            file,
            indent=4
        )


# ---------------- DUPLICATE PREVENTION ----------------

def setup_database():
    connection = sqlite3.connect(DATABASE_FILE)

    connection.execute("""
        CREATE TABLE IF NOT EXISTS sent_complaints (
            unique_key TEXT PRIMARY KEY
        )
    """)

    connection.commit()
    return connection


def already_sent(connection, unique_key):
    result = connection.execute(
        "SELECT 1 FROM sent_complaints WHERE unique_key = ?",
        (str(unique_key),)
    ).fetchone()

    return result is not None


def mark_as_sent(connection, unique_key):
    connection.execute(
        "INSERT OR IGNORE INTO sent_complaints (unique_key) VALUES (?)",
        (str(unique_key),)
    )
    connection.commit()


# ---------------- FETCH DATA ----------------

def fetch_complaints(start_date, end_date):
    offset = 0

    while True:
        params = {
            "$where": (
                f"created_date >= '{start_date}' "
                f"AND created_date < '{end_date}'"
            ),
            "$order": "created_date ASC, unique_key ASC",
            "$limit": PAGE_SIZE,
            "$offset": offset
        }

        response = requests.get(
            API_URL,
            params=params,
            timeout=60
        )

        response.raise_for_status()
        rows = response.json()

        if not rows:
            break

        yield from rows

        print(f"Fetched {len(rows)} records (offset={offset})")

        if len(rows) < PAGE_SIZE:
            break

        offset += PAGE_SIZE


# ---------------- SEND DATA ----------------

def process_period(start_date, end_date, producer, connection):
    sent_count = 0

    for complaint in fetch_complaints(start_date, end_date):

        unique_key = complaint.get("unique_key")

        if not unique_key:
            continue

        if already_sent(connection, unique_key):
            continue

        send_complaint(producer, complaint)

        # Wait for Kafka to confirm sending before saving the key.
        producer.flush()

        mark_as_sent(connection, unique_key)
        sent_count += 1

        if sent_count % 1000 == 0:
            print(f"Sent {sent_count} new complaints...")

    print(
        f"Finished period: {start_date} -> {end_date}. "
        f"New messages sent: {sent_count}"
    )


# ---------------- HISTORICAL BACKFILL ----------------

def historical_backfill(producer, connection):
    print("\nStarting historical backfill...")

    start = datetime.fromisoformat(START_DATE)
    end = datetime.now()

    current = start

    while current < end:
        next_day = current + timedelta(days=1)

        if next_day > end:
            next_day = end

        process_period(
            current.isoformat(timespec="seconds"),
            next_day.isoformat(timespec="seconds"),
            producer,
            connection
        )

        current = next_day

    save_checkpoint()
    print("Historical backfill completed!")


# ---------------- CONTINUOUS POLLING ----------------

def continuous_polling(producer, connection):
    print("\nStarting continuous polling...")

    while True:
        try:
            end = datetime.now()
            start = end - timedelta(days=LOOKBACK_DAYS)

            if start < datetime.fromisoformat(START_DATE):
                start = datetime.fromisoformat(START_DATE)

            print("\nChecking for new complaints...")

            process_period(
                start.isoformat(timespec="seconds"),
                end.isoformat(timespec="seconds"),
                producer,
                connection
            )

            save_checkpoint()

        except Exception as error:
            print("Polling error:", error)

        print(f"Waiting {POLL_INTERVAL} seconds...")
        time.sleep(POLL_INTERVAL)


# ---------------- MAIN ----------------

def main():
    print("NYC 311 Kafka Producer Started")

    producer = create_producer()
    connection = setup_database()

    checkpoint = load_checkpoint()

    try:
        if checkpoint["last_successful_poll"] is None:
            historical_backfill(producer, connection)
        else:
            print("Previous progress found. Skipping full backfill.")

        continuous_polling(producer, connection)

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        producer.flush()
        producer.close()
        connection.close()


if __name__ == "__main__":
    main()

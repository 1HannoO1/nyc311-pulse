import csv
import json
import os
import sys
import time
from datetime import date, timedelta

import requests

API_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
OUTPUT_CSV = os.path.join("data", "raw", "nyc311_2025.csv")
APP_TOKEN = os.getenv("NYC_OPEN_DATA_APP_TOKEN", "")
LIMIT = 50000
START_DATE = date(2025, 1, 1)
END_DATE = date(2026, 1, 1)  # exclusive

COLUMNS = [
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


def normalize_location(value) -> str:
    """Force location (GeoJSON dict, None, or scalar) to string."""
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def fetch_page(session, where, offset, max_retries=6):
    params = {
        "$limit": LIMIT,
        "$offset": offset,
        "$order": "unique_key",
        "$where": where,
    }
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(API_URL, params=params, timeout=180)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            if attempt == max_retries:
                raise
            wait_sec = 5 * attempt
            print(f"[Retry {attempt}/{max_retries}] {where[:40]} offset={offset} error={exc} -> waiting {wait_sec}s...")
            time.sleep(wait_sec)


def main():
    os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)

    session = requests.Session()
    if APP_TOKEN:
        session.headers.update({"X-App-Token": APP_TOKEN})

    # Optional argument: python fetch_nyc311_2025.py 2025-07-12  -> resume from that day (append)
    resume = len(sys.argv) > 1
    day = date.fromisoformat(sys.argv[1]) if resume else START_DATE
    total_rows = 0

    with open(OUTPUT_CSV, mode="a" if resume else "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore", restval="")
        if not resume:
            writer.writeheader()

        # One small request per day instead of one huge query: much faster and more reliable
        while day < END_DATE:
            next_day = day + timedelta(days=1)
            where = (f"created_date >= '{day.isoformat()}T00:00:00' "
                     f"AND created_date < '{next_day.isoformat()}T00:00:00'")

            offset = 0
            day_rows = 0
            while True:
                rows = fetch_page(session, where, offset)
                if not rows:
                    break
                for row in rows:
                    row["location"] = normalize_location(row.get("location"))
                writer.writerows(rows)
                fetched = len(rows)
                day_rows += fetched
                offset += fetched
                if fetched < LIMIT:
                    break

            total_rows += day_rows
            print(f"{day} | rows: {day_rows:,} | Total: {total_rows:,}")
            day = next_day

    print(f"Done! Saved {total_rows:,} rows to {OUTPUT_CSV}")


if __name__ == "__main__":
    main()
import json, os, time
import pandas as pd
import requests
from confluent_kafka import Producer

URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
TOPIC = "nyc311_dec"
STATE = "D:/live_state_dec.json"
POLL = 60
COLS = ("unique_key,created_date,closed_date,agency,agency_name,complaint_type,"
        "descriptor,location_type,incident_zip,incident_address,city,status,"
        "borough,open_data_channel_type,latitude,longitude")


def get(params):
   
    while True:
        try:
            r = requests.get(URL, params=params, timeout=60)
            data = r.json()
            if isinstance(data, list):
                return data
            print("API error:", data)
        except Exception as e:
            print("network problem, retrying in 30s:", type(e).__name__)
        time.sleep(30)


def to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


START = "2026-12-01T00:00:00.000"

if os.path.exists(STATE):
    last = json.load(open(STATE))["last"]
else:
    last = START
print("starting from:", last)

p = Producer({"bootstrap.servers": "localhost:9092",
              "broker.address.family": "v4"})

while True:
    rows = get({"$select": COLS,
                "$where": "created_date > '" + last + "'",
                "$order": "created_date ASC",
                "$limit": 5000})

    for r in rows:
        r["latitude"] = to_float(r.get("latitude"))
        r["longitude"] = to_float(r.get("longitude"))
        p.produce(TOPIC, key=r["unique_key"], value=json.dumps(r))
        p.poll(0)
    p.flush()

    if rows:
        last = rows[-1]["created_date"]
        json.dump({"last": last}, open(STATE, "w"))

    print(time.strftime("%H:%M:%S"), "| new rows:", len(rows), "| last:", last)

    if len(rows) < 5000:
        time.sleep(POLL)
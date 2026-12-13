# Task 6 - Streaming (Kafka + Spark)

## Architecture
Parquet / NYC Open Data API -> Kafka producer -> topic -> Spark Structured Streaming

## Setup (Windows, Java 8)
- Hadoop 3.3.6, Spark 3.5.x, Kafka 3.7.0 (Scala 2.13), Python 3.11
- Use `kafka_server.properties` (listeners/advertised.listeners = localhost:9092)
- Windows: set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G (kafka 3.7.0 script needs wmic)

## Run order
1. ZooKeeper: bin\windows\zookeeper-server-start.bat config\zookeeper.properties
2. Kafka: bin\windows\kafka-server-start.bat config\server.properties
3. Create topic: bin\windows\kafka-topics.bat --create --topic nyc311_dec --bootstrap-server localhost:9092
4. Producer (pick one):
   - Replay from cleaned Parquet: `python src/streaming/producer.py`
   - Live from API (backfill from 2026-12-01 then daily): `python src/streaming/live_producer.py`
5. Spark: spark-shell --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10

## Topic: nyc311_dec
~126,762 messages (2026-12-01 to 2026-12-12), JSON, key = unique_key.
Fields: unique_key, created_date, closed_date, agency, agency_name, complaint_type,
descriptor, location_type, incident_zip, incident_address, city, status, borough,
open_data_channel_type, latitude, longitude.

## Notes for the Spark part
- Source update frequency: Daily (per the NYC Open Data dataset page).
  Exact update time is not documented.
- Live data is not cleaned: `borough` can be "Unspecified" (convert to null).
- Paths in the producers are hardcoded to D:/ - change them for your machine.
- The latest record usually lags about one day behind the update date (observed once), so `new rows: 0` between updates is normal.
- Topic `nyc311_dec` holds ~126,762 messages (2026-12-01 to 2026-12-12) as of the backfill.

## TODO (Spark): aggregations by borough / complaint_type / time window, write results to HDFS.
# Real-Time Water Usage Analytics Pipeline

A real-time data engineering pipeline that ingests simulated smart-home water-usage sensor data, cleans it in flight, and streams live aggregations into a relational database — built with Kafka, Apache NiFi, Spark Structured Streaming, and Oracle.

## Architecture

```
CSV (simulated sensor data)
      │
      ▼  (Kafka producer, batched)
 Kafka topic: water_usage_raw
      │
      ▼  (Apache NiFi: parses & cleans raw records)
 Kafka topic: water_usage_clean
      │
      ▼  (Spark Structured Streaming: parses JSON, casts types)
      ├─▶ WATER_USAGE_RAW_SPARK      (raw archive, append)
      ├─▶ PART_OF_DAY_USAGE          (aggregated by morning/afternoon/evening/night)
      ├─▶ TIME_USAGE                (1-hour tumbling window totals)
      └─▶ DEVICE_USAGE               (total usage per device, ranked)
                │
                ▼
         Oracle Database (queried via SQL Developer)
```

**Why two Kafka topics?** The producer publishes raw CSV rows as-is to `water_usage_raw`. NiFi sits in between to validate/clean/reshape records into JSON before they land on `water_usage_clean`, which is the only topic the Spark job actually consumes. This separation means the raw feed and the validated feed are independently inspectable/replayable.

## Components

- **`src/pr.py`** — Kafka producer: streams a CSV of simulated water-usage events (flow rate, pressure, duration, device, time-of-day, weekday) to Kafka in batches of 500 with a delay between batches, to simulate live sensor ingestion.
- **Apache NiFi** (`docs/nifi-flow-template.xml`) — sits between the raw and clean topics. The exported flow template shows: `ConsumeKafka` reads raw CSV strings from `water_usage_raw` → `CSVReader`/`ConvertRecord` converts CSV to JSON → `EvaluateJsonPath` extracts `event_datetime` → `RouteOnAttribute` splits records into `valid_ts` / `invalid_ts` branches based on timestamp validity → valid records are published as JSON to `water_usage_clean` via `PublishKafkaRecord`, while invalid ones appear to be routed to a `PutFile` sink instead of being dropped silently.
- **`src/analysis.py`** — the core Spark Structured Streaming job:
  - Reads JSON records from `water_usage_clean`
  - Casts all fields to proper types (timestamps, doubles, ints)
  - Writes 4 parallel streaming sinks to Oracle via JDBC, each with its own checkpoint directory for fault tolerance:
    - Raw event archive
    - Total usage grouped by part of day
    - Total usage in 1-hour tumbling windows
    - Total usage grouped by device, ranked descending
- **Oracle DB** — final store, queried directly via SQL Developer for reporting (`SELECT ... ORDER BY TOTAL_USAGE DESC`, etc.)

## Data

Each event includes: `timestamp`, `device` (shower, kitchen_sink, etc.), `flow_rate_L_min`, `pressure_bar`, `duration_seconds`, `total_usage_liters`, `part_of_day`, `is_peak` (boolean), `weekday`.

## Tech stack

- Apache Kafka (`kafka-python` producer, ZooKeeper-managed broker)
- Apache NiFi (stream cleaning/routing)
- Apache Spark Structured Streaming (PySpark)
- Oracle Database (JDBC sink via `ojdbc8.jar`)
- Windows batch scripts for local orchestration (see `docs/commands.md`)

## Running it locally

```bash
# 1. Start ZooKeeper and Kafka (see docs/commands.md for exact Windows commands)
# 2. Create the topics
kafka-topics.bat --create --topic water_usage_raw --bootstrap-server localhost:9092
kafka-topics.bat --create --topic water_usage_clean --bootstrap-server localhost:9092

# 3. Start the producer
python src/pr.py

# 4. Import docs/nifi-flow-template.xml into NiFi (consumes water_usage_raw, produces cleaned JSON to water_usage_clean)
# 5. Submit the Spark job
spark-submit \
  --jars /path/to/ojdbc8.jar \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  src/analysis.py
```

Set credentials via environment variables before running:
```bash
export ORACLE_USER="c##water_user"
export ORACLE_PASSWORD="your_actual_password"
export ORACLE_JDBC_URL="jdbc:oracle:thin:@//your-host:1521/FREE"
```

## Known limitations

- ~~Database credentials were hardcoded~~ — fixed: `src/analysis.py` now reads `ORACLE_USER`/`ORACLE_PASSWORD`/`ORACLE_JDBC_URL` from environment variables and raises an error if they're missing.
- The NiFi flow template (`docs/nifi-flow-template.xml`) is included so the cleaning/routing logic is reviewable and re-importable into NiFi, rather than only described in prose.
- ~~Absolute Windows paths in `pr.py`~~ — fixed: the CSV path now defaults to `data/water_usage_numeric_timestamp.csv` relative to the script, overridable via the `WATER_USAGE_CSV` environment variable.
- **Spark checkpoint directories should not be committed** — they're large, environment-specific runtime state (hundreds of files per stream), not source code.
- No automated tests; correctness is validated manually via SQL Developer queries.

## License

MIT

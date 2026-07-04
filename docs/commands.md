# Local setup commands

Commands used to run this pipeline locally (Windows).

## Start ZooKeeper

```
bin\windows\zookeeper-server-start.bat config\zookeeper.properties
```

## Start Kafka

```
bin\windows\kafka-server-start.bat config\server.properties
```

## Create topics

```
bin\windows\kafka-topics.bat --create --topic water_usage_raw --bootstrap-server localhost:9092
bin\windows\kafka-topics.bat --create --topic water_usage_clean --bootstrap-server localhost:9092
```

## Producer / consumer (manual testing)

```
bin\windows\kafka-console-producer.bat --topic water_usage_raw --bootstrap-server localhost:9092

bin\windows\kafka-console-consumer.bat --topic water_usage_clean --from-beginning --bootstrap-server localhost:9092
bin\windows\kafka-console-consumer.bat --topic water_usage_raw --from-beginning --bootstrap-server localhost:9092
```

## List topics

```
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

## Start NiFi

NiFi UI: https://localhost:8443/nifi

> Login credentials are auto-generated per NiFi instance on first startup and are printed to the NiFi log — they are **not** included here. Check your own `nifi-app.log` for the generated username/password, and rotate them if this repo's history ever contained real credentials.

## Reset a Kafka consumer group's offsets

```
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group SECO5 --reset-offsets --to-latest --execute --topic water-all_devices
```

## Submit the Spark job

```
"C:\spark\spark-4.0.1-bin-hadoop3\bin\spark-submit.cmd" ^
  --jars "C:\spark\spark-4.0.1-bin-hadoop3\jars\ojdbc8.jar" ^
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 ^
  src/analysis.py
```

## SQL Developer queries

```sql
SELECT * FROM WATER_USAGE_RAW_SPARK;
SELECT COUNT(*) FROM WATER_USAGE_RAW_SPARK;

SELECT * FROM PART_OF_DAY_USAGE ORDER BY TOTAL_USAGE DESC;
SELECT * FROM TIME_USAGE;
SELECT * FROM DEVICE_USAGE ORDER BY TOTAL_USAGE DESC;

-- Cleanup
DROP TABLE WATER_USAGE_RAW PURGE;
DROP TABLE PART_OF_DAY_USAGE PURGE;
DROP TABLE TIME_USAGE PURGE;
DROP TABLE DEVICE_USAGE PURGE;
```

## Oracle listener

```
lsnrctl start
```

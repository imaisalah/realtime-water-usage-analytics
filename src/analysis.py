from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    sum as _sum,
    avg as _avg,
    count as _count,
    when
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

# ===============================
# SparkSession
# ===============================
spark = (
    SparkSession.builder
    .appName("WaterUsageAnalytics")
    .getOrCreate() #لو في SparkSession شغالة → هيرجعها // لو مفيش هيعمل جديدة
)
spark.sparkContext.setLogLevel("WARN")

# ===============================
# Read from Kafka
# ===============================
kafka_bootstrap_servers = "localhost:9092"
topic_name = "water_usage_clean"

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", topic_name)
    .option("startingOffsets", "earliest") # بيقرء من اول رسالة في التوبيك 
    .load()
)

value_df = raw_df.selectExpr("CAST(value AS STRING) AS json_str")

# ===============================
# JSON Schema
# ===============================
schema = StructType([
    StructField("event_ts", LongType(), True),
    StructField("event_datetime", StringType(), True),
    StructField("flow_rate_L_min", StringType(), True),
    StructField("pressure_bar", StringType(), True),
    StructField("duration_seconds", StringType(), True),
    StructField("total_usage_liters", StringType(), True),
    StructField("device", StringType(), True),
    StructField("part_of_day", StringType(), True),
    StructField("is_peak", StringType(), True),
    StructField("weekday", StringType(), True),
])

parsed_df = (
    value_df
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
)

typed_df = parsed_df.select( # data frame to schema(cast)
    col("event_ts").cast("long").alias("event_ts"),
    to_timestamp("event_datetime", "yyyy-MM-dd HH:mm:ss").alias("event_time"),
    col("flow_rate_L_min").cast("double").alias("flow_rate_L_min"),
    col("pressure_bar").cast("double").alias("pressure_bar"),
    col("duration_seconds").cast("int").alias("duration_seconds"),
    col("total_usage_liters").cast("double").alias("total_usage_liters"),
    col("device"),
    col("part_of_day"),
    # هنا خليناه 0 / 1 مرة واحدة بس
    when(col("is_peak") == "true", 1).otherwise(0).cast("int").alias("is_peak"),
    col("weekday")
)

# ===============================
# Debug على الكونسول
# ===============================
query_console = (
    typed_df.writeStream
    .outputMode("append") # بيضيف ع القديم و مش بيمسح القديم 
    .format("console") # يعرضها في الكونسول
    .option("truncate", False)
    .option("numRows", 20)    # توب 20
    .trigger(processingTime="10 seconds")
    .start() #to start query console
)

# ===============================
# # ===============================
# Write RAW data to Oracle
# ===============================
import os

jdbc_url = os.environ.get("ORACLE_JDBC_URL", "jdbc:oracle:thin:@//localhost:1521/FREE")
jdbc_user = os.environ.get("ORACLE_USER")
jdbc_password = os.environ.get("ORACLE_PASSWORD")

if not jdbc_user or not jdbc_password:
    raise RuntimeError(
        "Set ORACLE_USER and ORACLE_PASSWORD environment variables before running this job."
    )

raw_table = "WATER_USAGE_RAW_SPARK"
part_of_day_table = "PART_OF_DAY_USAGE"
TIME_USAGE_TBL   = "TIME_USAGE"
DEVICE_USAGE_TBL = "DEVICE_USAGE"



def write_to_oracle(batch_df, batch_id):
    rows = batch_df.count()
    print(f">>> Batch {batch_id} to Oracle (RAW), rows = {rows}")
    if rows == 0:
        return

    db_df = batch_df.select( # علشان اعمل data frame  لل الجدول 
        col("event_ts").cast("long").alias("EVENT_TS"),
        col("event_time").alias("EVENT_TIME"),
        col("flow_rate_L_min").cast("double").alias("FLOW_RATE"),
        col("pressure_bar").cast("double").alias("PRESSURE"),
        col("duration_seconds").cast("int").alias("DURATION"),
        col("total_usage_liters").cast("double").alias("TOTAL_USAGE"),
        col("device").alias("DEVICE"),
        col("part_of_day").alias("PART_OF_DAY"),
        col("is_peak").cast("int").alias("IS_PEAK"),
        col("weekday").alias("WEEKDAY")
    )

    (
        db_df.write # علشان اكتب عن طريق  JDBC و ده اجباري مع سبارك 
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", raw_table)   
        .option("user", jdbc_user)
        .option("password", jdbc_password)
        .option("driver", "oracle.jdbc.OracleDriver")
        .mode("append")
        .save()
    )


query_db = (
    typed_df.writeStream
    .outputMode("append")
    .foreachBatch(write_to_oracle)
    .option("checkpointLocation", "checkpoints/water_usage_raw_oracle_v3") #to save streem status in checkpoints => لو حاجة وقعت اقدر اجيبها
    .start()
)

# ===============================
# PART OF DAY USAGE (Morning / Afternoon / Evening / Night)
# ===============================

def write_part_of_day_usage(batch_df, batch_id):
    print(f">>> PART OF DAY Batch {batch_id}")

    df = (
        batch_df.groupBy("part_of_day")
        .agg(_sum("total_usage_liters").alias("TOTAL_USAGE"))
        .orderBy(col("TOTAL_USAGE").desc())
    )

    (
        df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", part_of_day_table)  
        .option("user", jdbc_user)
        .option("password", jdbc_password)
        .option("driver", "oracle.jdbc.OracleDriver")
        .mode("overwrite")  
        .save()
    )


part_usage_query = (
    typed_df.writeStream
    .outputMode("append")
    .foreachBatch(write_part_of_day_usage)
    .option("checkpointLocation", "checkpoints/part_usage_v2")
    .start()
)

# 3) TIME USAGE → TIME_USAGE
# ===============================
time_agg_df = (
    typed_df
    .groupBy(window(col("event_time"), "1 hour"))
    .agg(_sum("total_usage_liters").alias("TOTAL_USAGE"))
    .select(
        col("window.start").alias("START_TIME"),
        col("window.end").alias("END_TIME"),
        col("TOTAL_USAGE")
    )
)

def write_time_usage(batch_df, batch_id):
    print(f">>> TIME_USAGE Batch {batch_id}, rows = {batch_df.count()}")
    (
        batch_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", TIME_USAGE_TBL)
        .option("user", jdbc_user)
        .option("password", jdbc_password)
        .option("driver", "oracle.jdbc.OracleDriver")
        .mode("overwrite")
        .save()
    )

time_query = (
    time_agg_df.writeStream
    .outputMode("complete")
    .foreachBatch(write_time_usage)
    .option("checkpointLocation", "checkpoints/time_usage")
    .start()
)

# ===============================
# 4) DEVICE USAGE → DEVICE_USAGE
# ===============================
device_agg_df = (
    typed_df
    .groupBy("device")
    .agg(_sum("total_usage_liters").alias("TOTAL_USAGE"))
)

def write_device_usage(batch_df, batch_id):
    print(f">>> DEVICE_USAGE Batch {batch_id}, rows = {batch_df.count()}")
    (
        batch_df.orderBy(col("TOTAL_USAGE").desc())
        .write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", DEVICE_USAGE_TBL)
        .option("user", jdbc_user)
        .option("password", jdbc_password)
        .option("driver", "oracle.jdbc.OracleDriver")
        .mode("overwrite")
        .save()
    )

device_query = (
    device_agg_df.writeStream
    .outputMode("complete")
    .foreachBatch(write_device_usage)
    .option("checkpointLocation", "checkpoints/device_usage")
    .start()
)

spark.streams.awaitAnyTermination() # بيستنى لحد م كل ال streem تخلص 

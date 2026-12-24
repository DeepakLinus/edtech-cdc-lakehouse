"""Append every Debezium change event from Kafka to one Iceberg Bronze table."""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLE = "lake.bronze.cdc_events"

parser = argparse.ArgumentParser()
parser.add_argument("--every", type=int, help="keep streaming, one batch every N seconds")
every = parser.parse_args().every
trigger = {"processingTime": f"{every} seconds"} if every else {"availableNow": True}

spark = SparkSession.builder.appName("bronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        source_table    STRING,
        op              STRING,
        lsn             BIGINT,
        event_ts        TIMESTAMP,
        record_key      STRING,
        payload         STRING,
        kafka_partition INT,
        kafka_offset    BIGINT,
        ingested_at     TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (days(event_ts))
""")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "redpanda:9092")
    .option("subscribePattern", r"edtech\.public\..*")
    .option("startingOffsets", "earliest")
    .load()
)

value = F.col("value").cast("string")
source_ms = F.get_json_object(value, "$.source.ts_ms").cast("bigint")

events = (
    raw.where(F.col("value").isNotNull())  # tombstones carry no data
    .select(
        F.element_at(F.split("topic", r"\."), -1).alias("source_table"),
        F.get_json_object(value, "$.op").alias("op"),
        F.get_json_object(value, "$.source.lsn").cast("bigint").alias("lsn"),
        F.timestamp_millis(source_ms).alias("event_ts"),
        F.col("key").cast("string").alias("record_key"),
        value.alias("payload"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.current_timestamp().alias("ingested_at"),
    )
)

query = (
    events.writeStream.format("iceberg")
    .outputMode("append")
    .option("checkpointLocation", "/checkpoints/bronze_cdc_events")
    .option("fanout-enabled", "true")
    .trigger(**trigger)
    .toTable(TABLE)
)
query.awaitTermination()
print("Bronze rows:", spark.table(TABLE).count())

"""Merge Bronze change events into one current-state Silver table per source."""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from tables import TABLES

META = {"_lsn": "BIGINT", "is_deleted": "BOOLEAN", "_event_ts": "TIMESTAMP"}

spark = SparkSession.builder.appName("silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def ensure_table(name, cols):
    """Create the table, or add columns that are new in tables.py."""
    target = f"lake.silver.{name}"
    all_cols = {**cols, **META}
    ddl = ", ".join(f"{c} {t}" for c, t in all_cols.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({ddl}) USING iceberg")
    existing = spark.table(target).columns
    for col, dtype in all_cols.items():
        if col not in existing:
            spark.sql(f"ALTER TABLE {target} ADD COLUMN {col} {dtype}")


def to_ts(col):
    """Debezium sends timestamptz as ISO text and timestamp as microseconds."""
    return F.when(
        col.rlike(r"^\d+$"), F.timestamp_micros(col.cast("bigint"))
    ).otherwise(F.to_timestamp(col))


def latest_rows(events, name, cols):
    """Parse one table's events and keep only the newest event per key."""
    key = next(iter(cols))
    fields = ", ".join(
        f"{c}: {'STRING' if t == 'TIMESTAMP' else t}" for c, t in cols.items()
    )
    schema = f"before STRUCT<{fields}>, after STRUCT<{fields}>"
    parsed = (
        events.where(F.col("source_table") == name)
        .withColumn("j", F.from_json("payload", schema))
        .withColumn("row", F.coalesce("j.after", "j.before"))
    )
    rows = parsed.select(
        *[
            (to_ts(F.col(f"row.{c}")) if t == "TIMESTAMP" else F.col(f"row.{c}")).alias(c)
            for c, t in cols.items()
        ],
        F.col("lsn").alias("_lsn"),
        (F.col("op") == "d").alias("is_deleted"),
        F.col("event_ts").alias("_event_ts"),
        F.col("kafka_offset"),
    )
    newest = Window.partitionBy(key).orderBy(F.desc("_lsn"), F.desc("kafka_offset"))
    return (
        rows.withColumn("rn", F.row_number().over(newest))
        .where("rn = 1")
        .drop("rn", "kafka_offset")
    )


def merge_batch(batch, batch_id):
    batch.persist()
    session = batch.sparkSession
    for name, cols in TABLES.items():
        key = next(iter(cols))
        rows = latest_rows(batch, name, cols).persist()
        if rows.where(F.col(key).isNull()).count():
            raise ValueError(f"{name}: null {key}, check types in tables.py")
        count = rows.count()
        if count:
            rows.createOrReplaceTempView("changes")
            session.sql(f"""
                MERGE INTO lake.silver.{name} t
                USING changes s ON t.{key} = s.{key}
                WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            print(f"batch {batch_id}: {name}: {count} keys")
        rows.unpersist()
    batch.unpersist()


spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
for table_name, columns in TABLES.items():
    ensure_table(table_name, columns)

query = (
    spark.readStream.format("iceberg")
    .load("lake.bronze.cdc_events")
    .writeStream.foreachBatch(merge_batch)
    .option("checkpointLocation", "/checkpoints/silver")
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
print("Silver done")

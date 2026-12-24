"""DataFrame logic for the Silver layer, kept free of I/O so it can be tested."""
from pyspark.sql import Window
from pyspark.sql import functions as F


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

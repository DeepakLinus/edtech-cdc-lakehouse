"""Merge Bronze change events into one current-state Silver table per source."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tables import TABLES
from transforms import latest_rows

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

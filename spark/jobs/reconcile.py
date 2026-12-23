"""Compare every row in Postgres with the active rows in Silver."""
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tables import TABLES

spark = SparkSession.builder.appName("reconcile").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

failed = False
for name, cols in TABLES.items():
    postgres = (
        spark.read.format("jdbc")
        .option("url", "jdbc:postgresql://postgres:5432/edtech")
        .option("driver", "org.postgresql.Driver")
        .option("user", "edtech")
        .option("password", "edtech")
        .option("dbtable", f"public.{name}")
        .load()
        .select(*[F.col(c).cast(t).alias(c) for c, t in cols.items()])
    )
    silver = spark.table(f"lake.silver.{name}").where("NOT is_deleted").select(*cols)
    missing = postgres.exceptAll(silver).count()
    extra = silver.exceptAll(postgres).count()
    ok = missing == 0 and extra == 0
    failed = failed or not ok
    print(f"{'OK  ' if ok else 'FAIL'} {name}: postgres={postgres.count()} "
          f"silver={silver.count()} missing={missing} extra={extra}")

sys.exit(1 if failed else 0)

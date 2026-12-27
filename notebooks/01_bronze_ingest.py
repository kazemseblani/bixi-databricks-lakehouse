# Databricks notebook source
CATALOG = spark.catalog.currentCatalog()
SCHEMA = "bixi"
VOLUME = "landing"

VOLUME_ROOT = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
SOURCES = {
    # name: (raw folder, bronze table)
    "legacy":  (f"{VOLUME_ROOT}/trips/legacy",  f"{CATALOG}.{SCHEMA}.bronze_trips_legacy"),
    "current": (f"{VOLUME_ROOT}/trips/current", f"{CATALOG}.{SCHEMA}.bronze_trips_current"),
}
CHECKPOINT_ROOT = f"{VOLUME_ROOT}/_checkpoints"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
for raw_dir, _ in SOURCES.values():
    dbutils.fs.mkdirs(raw_dir)
print("Upload the CSVs now (see step 3).")

# COMMAND ----------

for name, (raw_dir, _) in SOURCES.items():
    files = dbutils.fs.ls(raw_dir)
    print(f"{name}: {len(files)} file(s)")
    for f in files:
        print("  ", f.name, f.size)

# COMMAND ----------

from pyspark.sql import functions as F


def ingest_to_bronze(name: str, raw_dir: str, table: str) -> None:
    """Incrementally load new CSV files into a bronze Delta table, all columns as strings."""
    if not dbutils.fs.ls(raw_dir):
        print(f"[{name}] no files found, skipping")
        return

    checkpoint = f"{CHECKPOINT_ROOT}/{name}"
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", checkpoint)
        .load(raw_dir)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()
    print(f"[{name}] loaded into {table}")


for source_name, (source_dir, bronze_table) in SOURCES.items():
    ingest_to_bronze(source_name, source_dir, bronze_table)

# COMMAND ----------

for source_name, (_, bronze_table) in SOURCES.items():
    if spark.catalog.tableExists(bronze_table):
        print(f"--- {bronze_table}: {spark.table(bronze_table).count():,} rows")
        spark.table(bronze_table).printSchema()
        display(spark.table(bronze_table).limit(5))

# COMMAND ----------


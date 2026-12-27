# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = spark.catalog.currentCatalog()
SCHEMA = "bixi"

SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_trips"
DIM_STATION = f"{CATALOG}.{SCHEMA}.dim_station"
DIM_DATE = f"{CATALOG}.{SCHEMA}.dim_date"
FCT_TRIPS = f"{CATALOG}.{SCHEMA}.fct_trips"
AGG_DAILY = f"{CATALOG}.{SCHEMA}.agg_daily_station_departures"

silver = spark.table(SILVER_TABLE)

# COMMAND ----------

def station_side(prefix: str):
    return silver.select(
        F.col(f"{prefix}_station_name").alias("station_name"),
        F.col(f"{prefix}_borough").alias("borough"),
        F.col(f"{prefix}_lat").alias("lat"),
        F.col(f"{prefix}_lon").alias("lon"),
    )


stations = (
    station_side("start").unionByName(station_side("end"))
    .groupBy("station_name")
    .agg(
        F.max("borough").alias("borough"),
        F.round(F.avg("lat"), 6).alias("lat"),
        F.round(F.avg("lon"), 6).alias("lon"),
        F.countDistinct("borough").alias("borough_variants"),
        F.countDistinct("lat").alias("lat_variants"),
    )
)
print("Stations with >1 borough:", stations.filter("borough_variants > 1").count(),
      "| with >1 latitude value:", stations.filter("lat_variants > 1").count())

dim_station = stations.select(
    F.xxhash64("station_name").alias("station_key"),
    "station_name", "borough", "lat", "lon",
    F.col("lat").isNotNull().alias("has_coordinates"),
)
dim_station.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_STATION)

# COMMAND ----------

bounds = silver.agg(F.min("trip_date").alias("first_date"), F.max("trip_date").alias("last_date")).first()

dim_date = (
    spark.sql(f"SELECT explode(sequence(DATE'{bounds.first_date}', DATE'{bounds.last_date}', INTERVAL 1 DAY)) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "E").alias("day_name"),
        F.dayofweek("date").alias("day_of_week"),          # 1 = Sunday
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )
)
dim_date.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DIM_DATE)

# COMMAND ----------

fct_trips = silver.select(
    "trip_id",
    F.date_format("trip_date", "yyyyMMdd").cast("int").alias("date_key"),
    F.xxhash64("start_station_name").alias("start_station_key"),
    F.xxhash64("end_station_name").alias("end_station_key"),
    F.hour("start_ts_local").alias("start_hour"),
    "start_ts_utc", "end_ts_utc", "start_ts_local",
    "duration_sec", "is_short_trip", "source_format",
)
fct_trips.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(FCT_TRIPS)

agg_daily = (
    spark.table(FCT_TRIPS)
    .groupBy("date_key", "start_station_key")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.avg("duration_sec") / 60, 2).alias("avg_duration_min"),
        F.sum(F.col("is_short_trip").cast("int")).alias("short_trips"),
    )
)
agg_daily.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(AGG_DAILY)

# COMMAND ----------

fct = spark.table(FCT_TRIPS)
dim_station_tbl = spark.table(DIM_STATION)
dim_date_tbl = spark.table(DIM_DATE)

fct_rows = fct.count()

checks = {
    "fact rows == silver rows": fct_rows == silver.count(),
    "trip_id is unique": fct_rows == fct.select("trip_id").distinct().count(),
    "all date_keys exist in dim_date":
        fct.join(dim_date_tbl, "date_key", "left_anti").count() == 0,
    "all start_station_keys exist":
        fct.join(dim_station_tbl, fct["start_station_key"] == dim_station_tbl["station_key"], "left_anti").count() == 0,
    "all end_station_keys exist":
        fct.join(dim_station_tbl, fct["end_station_key"] == dim_station_tbl["station_key"], "left_anti").count() == 0,
}
for name, passed in checks.items():
    print("PASS" if passed else "FAIL", "-", name)

DESCRIPTIONS = {
    DIM_STATION: "One row per BIXI station. Stations without published coordinates have has_coordinates = false.",
    DIM_DATE: "Calendar dimension covering the trip date range (local Montréal date).",
    FCT_TRIPS: "One row per validated BIXI trip. Rows failing quality rules are in silver_trips_quarantine.",
    AGG_DAILY: "Trips, average duration and short-trip count per day and departure station.",
}
for table, text in DESCRIPTIONS.items():
    spark.sql(f"COMMENT ON TABLE {table} IS '{text}'")

# Sanity view: trips per month
display(
    fct.join(dim_date_tbl, "date_key")
    .groupBy("year", "month", "month_name").count().orderBy("year", "month")
)

# COMMAND ----------

assert all(checks.values()), "Gold integrity checks failed"
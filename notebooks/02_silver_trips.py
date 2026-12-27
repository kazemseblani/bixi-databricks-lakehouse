# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = spark.catalog.currentCatalog()
SCHEMA = "bixi"

BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_trips_current"
SILVER_TABLE = f"{CATALOG}.{SCHEMA}.silver_trips"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.silver_trips_quarantine"

LOCAL_TZ = "America/Toronto"
SOURCE_FORMAT = "current"
DEDUP_KEY = ["start_ts_utc", "end_ts_utc", "start_station_name", "end_station_name"]

LAT_RANGE = (44.5, 46.5)            # loose box around Greater Montréal
LON_RANGE = (-75.0, -72.5)
COORD_PLACEHOLDER = -1              # used by the source when a station has no coordinates
MAX_DURATION_SEC = 24 * 3600        # longer trips are treated as data errors
SHORT_TRIP_SEC = 60                 # flagged, not removed

# COMMAND ----------

def clean_text(col_name: str):
    """Trim a string column and turn empty strings into NULL."""
    return F.expr(f"nullif(trim(`{col_name}`), '')")


def to_coordinate(col_name: str):
    """Cast to double; invalid values and the -1 placeholder become NULL."""
    return F.expr(f"nullif(try_cast(`{col_name}` as double), {COORD_PLACEHOLDER})")


def epoch_ms_to_ts(col_name: str):
    """Epoch milliseconds (string) to a UTC timestamp; invalid values become NULL."""
    return F.expr(f"timestamp_millis(try_cast(`{col_name}` as bigint))")


bronze = spark.table(BRONZE_TABLE)

parsed = (
    bronze.select(
        clean_text("STARTSTATIONNAME").alias("start_station_name"),
        clean_text("STARTSTATIONARRONDISSEMENT").alias("start_borough"),
        to_coordinate("STARTSTATIONLATITUDE").alias("start_lat"),
        to_coordinate("STARTSTATIONLONGITUDE").alias("start_lon"),
        clean_text("ENDSTATIONNAME").alias("end_station_name"),
        clean_text("ENDSTATIONARRONDISSEMENT").alias("end_borough"),
        to_coordinate("ENDSTATIONLATITUDE").alias("end_lat"),
        to_coordinate("ENDSTATIONLONGITUDE").alias("end_lon"),
        epoch_ms_to_ts("STARTTIMEMS").alias("start_ts_utc"),
        epoch_ms_to_ts("ENDTIMEMS").alias("end_ts_utc"),
        F.col("STARTTIMEMS").alias("raw_start_ms"),
        F.col("ENDTIMEMS").alias("raw_end_ms"),
        F.col("_source_file").alias("source_file"),
    )
    .withColumn("duration_sec", F.col("end_ts_utc").cast("long") - F.col("start_ts_utc").cast("long"))
    .withColumn("start_ts_local", F.from_utc_timestamp("start_ts_utc", LOCAL_TZ))
    .withColumn("trip_date", F.to_date("start_ts_local"))
    .withColumn("source_format", F.lit(SOURCE_FORMAT))
)

# COMMAND ----------

def in_range(col_name: str, bounds: tuple):
    return F.col(col_name).between(*bounds)


def outside_area(lat_col: str, lon_col: str):
    """TRUE only when coordinates are present but fall outside the expected area."""
    inside = in_range(lat_col, LAT_RANGE) & in_range(lon_col, LON_RANGE)
    return F.col(lat_col).isNotNull() & F.coalesce(~inside, F.lit(True))


# rule name -> condition that is TRUE when the row FAILS the rule
RULES = {
    "missing_start_timestamp": F.col("start_ts_utc").isNull(),
    "missing_end_timestamp": F.col("end_ts_utc").isNull(),
    "non_positive_duration": F.coalesce(F.col("duration_sec") <= 0, F.lit(False)),
    "duration_over_24h": F.coalesce(F.col("duration_sec") > MAX_DURATION_SEC, F.lit(False)),
    "missing_start_station": F.col("start_station_name").isNull(),
    "missing_end_station": F.col("end_station_name").isNull(),
    "coordinates_out_of_area": outside_area("start_lat", "start_lon") | outside_area("end_lat", "end_lon"),
}

failed_rules = F.filter(
    F.array(*[F.when(cond, F.lit(name)) for name, cond in RULES.items()]),
    lambda rule: rule.isNotNull(),
)
flagged = parsed.withColumn("failed_rules", failed_rules)

# COMMAND ----------

quarantine = flagged.filter(F.size("failed_rules") > 0)

clean = (
    flagged.filter(F.size("failed_rules") == 0)
    .drop("failed_rules", "raw_start_ms", "raw_end_ms")
    .dropDuplicates(DEDUP_KEY)
    .withColumn("trip_id", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in DEDUP_KEY]), 256))
    .withColumn("is_short_trip", F.col("duration_sec") < SHORT_TRIP_SEC)
)

(quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE))
(clean.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE))
print("silver and quarantine written")

# COMMAND ----------

bronze_n = spark.table(BRONZE_TABLE).count()
silver_n = spark.table(SILVER_TABLE).count()
quarantine_n = spark.table(QUARANTINE_TABLE).count()
print(f"bronze {bronze_n:,} | silver {silver_n:,} | quarantine {quarantine_n:,} "
      f"| duplicates removed {bronze_n - silver_n - quarantine_n:,}")

print("\nRows failing each rule:")
display(spark.table(QUARANTINE_TABLE)
        .select(F.explode("failed_rules").alias("rule"))
        .groupBy("rule").count().orderBy(F.desc("count")))

print("Duration (seconds) distribution in silver:")
display(spark.table(SILVER_TABLE).selectExpr(
    "min(duration_sec) as min_s",
    "percentile_approx(duration_sec, 0.5) as median_s",
    "percentile_approx(duration_sec, 0.99) as p99_s",
    "max(duration_sec) as max_s"))

print("Trips by local start hour (expect commute peaks around 8 and 17):")
display(spark.table(SILVER_TABLE)
        .groupBy(F.hour("start_ts_local").alias("hour")).count().orderBy("hour"))

# COMMAND ----------

q = spark.table(QUARANTINE_TABLE)

# 1) Coordinates: which side is the problem, and what do the values look like?
only_coords = q.filter(F.array_contains("failed_rules", "coordinates_out_of_area") & (F.size("failed_rules") == 1))
print("Rows failing ONLY the coordinates rule:", f"{only_coords.count():,}")
display(only_coords.select(
    F.col("start_lat").isNull().alias("start_coords_null"),
    F.col("end_lat").isNull().alias("end_coords_null"),
).groupBy("start_coords_null", "end_coords_null").count())
display(only_coords.select(
    "start_station_name", "start_lat", "start_lon", "end_station_name", "end_lat", "end_lon"
).limit(15))

# 2) Timestamps: null in the raw data, or present but unparseable?
ts_bad = q.filter(F.array_contains("failed_rules", "missing_timestamp"))
display(ts_bad.groupBy(
    F.col("raw_start_ms").isNull().alias("raw_start_null"),
    F.col("raw_end_ms").isNull().alias("raw_end_null"),
).count())
display(ts_bad.select("raw_start_ms", "raw_end_ms", "start_station_name", "end_station_name").limit(10))

# COMMAND ----------

silver = spark.table(SILVER_TABLE)
print("Trips touching a station without coordinates:",
      f"{silver.filter(F.col('start_lat').isNull() | F.col('end_lat').isNull()).count():,}")
display(silver.filter(F.col("start_lat").isNull()).groupBy("start_station_name").count().orderBy(F.desc("count")).limit(10))

# COMMAND ----------

QUARANTINE_MAX_SHARE = 0.05   # fail the run if more than 5% of rows are quarantined
quarantine_share = quarantine_n / bronze_n
assert quarantine_share <= QUARANTINE_MAX_SHARE, (
    f"Quarantine share {quarantine_share:.1%} exceeds {QUARANTINE_MAX_SHARE:.0%}"
)
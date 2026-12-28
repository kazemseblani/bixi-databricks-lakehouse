"""Silver-layer logic for BIXI trips (2022+ file layout).

Pure DataFrame-in / DataFrame-out functions, so they can be unit-tested locally.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

LAT_RANGE = (44.5, 46.5)            # loose box around Greater Montréal
LON_RANGE = (-75.0, -72.5)
COORD_PLACEHOLDER = -1              # the source uses -1 when a station has no coordinates
MAX_DURATION_SEC = 24 * 3600        # longer trips are treated as data errors
SHORT_TRIP_SEC = 60                 # flagged, not removed
LOCAL_TZ = "America/Toronto"
SOURCE_FORMAT = "current"
DEDUP_KEY = ["start_ts_utc", "end_ts_utc", "start_station_name", "end_station_name"]


def clean_text(col_name: str) -> Column:
    """Trim a string column and turn empty strings into NULL."""
    return F.expr(f"nullif(trim(`{col_name}`), '')")


def to_coordinate(col_name: str) -> Column:
    """Cast to double; invalid values and the -1 placeholder become NULL."""
    return F.expr(f"nullif(try_cast(`{col_name}` as double), {COORD_PLACEHOLDER})")


def epoch_ms_to_ts(col_name: str) -> Column:
    """Epoch milliseconds (string) to a UTC timestamp; invalid values become NULL."""
    return F.expr(f"timestamp_millis(try_cast(`{col_name}` as bigint))")


def parse_current(bronze: DataFrame) -> DataFrame:
    """Rename, type and derive columns from the bronze table of the 2022+ format."""
    return (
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


def _in_range(col_name: str, bounds: tuple) -> Column:
    return F.col(col_name).between(*bounds)


def _outside_area(lat_col: str, lon_col: str) -> Column:
    """TRUE only when coordinates are present but fall outside the expected area."""
    inside = _in_range(lat_col, LAT_RANGE) & _in_range(lon_col, LON_RANGE)
    return F.col(lat_col).isNotNull() & F.coalesce(~inside, F.lit(True))


def build_rules() -> dict[str, Column]:
    """Rule name -> condition that is TRUE when the row FAILS the rule."""
    return {
        "missing_start_timestamp": F.col("start_ts_utc").isNull(),
        "missing_end_timestamp": F.col("end_ts_utc").isNull(),
        "non_positive_duration": F.coalesce(F.col("duration_sec") <= 0, F.lit(False)),
        "duration_over_24h": F.coalesce(F.col("duration_sec") > MAX_DURATION_SEC, F.lit(False)),
        "missing_start_station": F.col("start_station_name").isNull(),
        "missing_end_station": F.col("end_station_name").isNull(),
        "coordinates_out_of_area": _outside_area("start_lat", "start_lon")
        | _outside_area("end_lat", "end_lon"),
    }


def flag_failed_rules(parsed: DataFrame) -> DataFrame:
    """Add a `failed_rules` array column listing every rule the row fails."""
    failed = F.filter(
        F.array(*[F.when(cond, F.lit(name)) for name, cond in build_rules().items()]),
        lambda rule: rule.isNotNull(),
    )
    return parsed.withColumn("failed_rules", failed)


def build_quarantine(flagged: DataFrame) -> DataFrame:
    return flagged.filter(F.size("failed_rules") > 0)


def build_silver(flagged: DataFrame) -> DataFrame:
    """Valid rows only: deduplicated, with a stable trip_id and a short-trip flag."""
    return (
        flagged.filter(F.size("failed_rules") == 0)
        .drop("failed_rules", "raw_start_ms", "raw_end_ms")
        .dropDuplicates(DEDUP_KEY)
        .withColumn("trip_id", F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in DEDUP_KEY]), 256))
        .withColumn("is_short_trip", F.col("duration_sec") < SHORT_TRIP_SEC)
    )
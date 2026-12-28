from datetime import date, datetime

import pytest
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql import functions as F

from bixi import silver

BRONZE_COLUMNS = [
    "STARTSTATIONNAME", "STARTSTATIONARRONDISSEMENT", "STARTSTATIONLATITUDE", "STARTSTATIONLONGITUDE",
    "ENDSTATIONNAME", "ENDSTATIONARRONDISSEMENT", "ENDSTATIONLATITUDE", "ENDSTATIONLONGITUDE",
    "STARTTIMEMS", "ENDTIMEMS", "_source_file",
]
SCHEMA = StructType([StructField(c, StringType(), True) for c in BRONZE_COLUMNS])

START_MS = 1682553600000        # 2023-04-27 00:00:00 UTC = 2023-04-26 20:00 in Montréal
TEN_MINUTES_MS = 600_000


def valid_row(**overrides):
    row = {
        "STARTSTATIONNAME": "Station A", "STARTSTATIONARRONDISSEMENT": "Le Plateau-Mont-Royal",
        "STARTSTATIONLATITUDE": "45.52", "STARTSTATIONLONGITUDE": "-73.58",
        "ENDSTATIONNAME": "Station B", "ENDSTATIONARRONDISSEMENT": "Ville-Marie",
        "ENDSTATIONLATITUDE": "45.50", "ENDSTATIONLONGITUDE": "-73.57",
        "STARTTIMEMS": str(START_MS), "ENDTIMEMS": str(START_MS + TEN_MINUTES_MS),
        "_source_file": "trips_2023.csv",
    }
    row.update(overrides)
    return row


def run_pipeline(spark, rows):
    """Run the silver logic on synthetic bronze rows; return (flagged, silver, quarantine)."""
    bronze = spark.createDataFrame([tuple(r[c] for c in BRONZE_COLUMNS) for r in rows], SCHEMA)
    flagged = silver.flag_failed_rules(silver.parse_current(bronze))
    return flagged, silver.build_silver(flagged), silver.build_quarantine(flagged)


def test_valid_trip_is_typed_and_converted_to_local_time(spark):
    _, clean, quarantine = run_pipeline(spark, [valid_row()])
    assert quarantine.count() == 0
    row = clean.select(
        F.date_format("start_ts_utc", "yyyy-MM-dd HH:mm:ss").alias("utc"),
        F.date_format("start_ts_local", "yyyy-MM-dd HH:mm:ss").alias("local"),
        "trip_date", "duration_sec", "is_short_trip", "start_lat",
    ).collect()[0]
    assert row.utc == "2023-04-27 00:00:00"
    assert row.local == "2023-04-26 20:00:00"        # Montréal is UTC-4 in April
    assert row.trip_date == date(2023, 4, 26)        # local date, not the UTC date
    assert row.duration_sec == 600
    assert row.is_short_trip is False
    assert row.start_lat == pytest.approx(45.52)


@pytest.mark.parametrize(
    "rule, overrides",
    [
        ("missing_start_timestamp", {"STARTTIMEMS": None}),
        ("missing_end_timestamp", {"ENDTIMEMS": None}),
        ("non_positive_duration", {"ENDTIMEMS": str(START_MS - 1000)}),
        ("duration_over_24h", {"ENDTIMEMS": str(START_MS + 90_000_000)}),
        ("missing_start_station", {"STARTSTATIONNAME": ""}),
        ("missing_end_station", {"ENDSTATIONNAME": None}),
        ("coordinates_out_of_area", {"STARTSTATIONLATITUDE": "10.0"}),
    ],
)
def test_each_rule_sends_the_row_to_quarantine(spark, rule, overrides):
    _, clean, quarantine = run_pipeline(spark, [valid_row(**overrides)])
    assert clean.count() == 0
    assert rule in quarantine.collect()[0].failed_rules


def test_placeholder_coordinates_become_null_and_are_not_quarantined(spark):
    _, clean, quarantine = run_pipeline(
        spark, [valid_row(ENDSTATIONNAME="Smith / Peel", ENDSTATIONLATITUDE="-1", ENDSTATIONLONGITUDE="-1")]
    )
    assert quarantine.count() == 0
    row = clean.collect()[0]
    assert row.end_lat is None and row.end_lon is None


def test_short_trip_is_flagged_not_rejected(spark):
    _, clean, quarantine = run_pipeline(spark, [valid_row(ENDTIMEMS=str(START_MS + 30_000))])
    assert quarantine.count() == 0
    assert clean.collect()[0].is_short_trip is True


def test_duplicates_are_removed_and_trip_id_is_stable(spark):
    rows = [valid_row(_source_file="a.csv"), valid_row(_source_file="b.csv")]
    _, clean, _ = run_pipeline(spark, rows)
    assert clean.count() == 1
    first = clean.collect()[0].trip_id
    _, clean_again, _ = run_pipeline(spark, rows)
    assert clean_again.collect()[0].trip_id == first
    assert len(first) == 64


def test_station_names_are_trimmed(spark):
    _, clean, _ = run_pipeline(spark, [valid_row(STARTSTATIONNAME="  Station A  ")])
    assert clean.collect()[0].start_station_name == "Station A"
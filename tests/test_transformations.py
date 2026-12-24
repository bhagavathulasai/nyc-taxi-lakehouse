"""Tests for the silver functions and the quality check, on small made-up data.

In Databricks, run the notebook notebooks/run_tests.
"""

from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from quality import stop_if_problems
from transformations import (
    add_quality_warning,
    add_reject_reason,
    add_trip_id,
    add_zone_names,
    clean_trips,
    clean_zones,
)

TRIP_SCHEMA = """
    VendorID int, tpep_pickup_datetime timestamp_ntz, tpep_dropoff_datetime timestamp_ntz,
    passenger_count bigint, trip_distance double, RatecodeID bigint, store_and_fwd_flag string,
    PULocationID int, DOLocationID int, payment_type bigint, fare_amount double, extra double,
    mta_tax double, tip_amount double, tolls_amount double, improvement_surcharge double,
    total_amount double, congestion_surcharge double, Airport_fee double,
    cbd_congestion_fee double, request_source string, _source_file string
"""

# One normal trip. Each test changes only the values it is about.
GOOD_TRIP = {
    "VendorID": 1,
    "tpep_pickup_datetime": datetime(2026, 1, 5, 10, 0),
    "tpep_dropoff_datetime": datetime(2026, 1, 5, 10, 15),
    "passenger_count": 2,
    "trip_distance": 3.0,
    "RatecodeID": 1,
    "store_and_fwd_flag": "N",
    "PULocationID": 4,
    "DOLocationID": 5,
    "payment_type": 1,
    "fare_amount": 10.0,
    "extra": 1.0,
    "mta_tax": 0.5,
    "tip_amount": 2.0,
    "tolls_amount": 0.0,
    "improvement_surcharge": 1.0,
    "total_amount": 14.5,
    "congestion_surcharge": 0.0,
    "Airport_fee": 0.0,
    "cbd_congestion_fee": 0.0,
    "request_source": None,
    "_source_file": "yellow_tripdata_2026-01.parquet",
}


@pytest.fixture(scope="module")
def spark():
    # Databricks already has a session, so getOrCreate returns that one.
    return SparkSession.builder.getOrCreate()


def make_trip(spark, **changes):
    """Return a DataFrame with one trip: GOOD_TRIP with some values changed."""
    trip = {**GOOD_TRIP, **changes}
    return spark.createDataFrame([tuple(trip.values())], TRIP_SCHEMA)


def make_clean_trip(spark, **changes):
    """Return one trip after the silver cleaning steps, as a row."""
    trip = add_trip_id(make_trip(spark, **changes))
    return add_quality_warning(clean_trips(trip)).first()


# ---------- add_trip_id ----------

def test_identical_trips_get_the_same_id(spark):
    trips = make_trip(spark).union(make_trip(spark))
    assert add_trip_id(trips).select("trip_id").distinct().count() == 1


def test_trips_with_one_different_value_get_different_ids(spark):
    trips = make_trip(spark).union(make_trip(spark, tip_amount=3.0))
    assert add_trip_id(trips).select("trip_id").distinct().count() == 2


def test_a_null_in_a_different_column_changes_the_id(spark):
    trips = make_trip(spark, extra=None, mta_tax=1.0).union(make_trip(spark, extra=1.0, mta_tax=None))
    assert add_trip_id(trips).select("trip_id").distinct().count() == 2


# ---------- add_reject_reason ----------

def test_good_trip_is_not_rejected(spark):
    assert add_reject_reason(make_trip(spark)).first()["reject_reason"] is None


@pytest.mark.parametrize("changes, reason", [
    ({"tpep_pickup_datetime": None}, "missing pickup or dropoff time"),
    ({"tpep_dropoff_datetime": None}, "missing pickup or dropoff time"),
    ({"tpep_dropoff_datetime": datetime(2026, 1, 5, 9, 0)}, "dropoff before pickup"),
    ({"tpep_pickup_datetime": datetime(2025, 12, 31, 23, 59)}, "pickup outside project period"),
    ({"tpep_pickup_datetime": datetime(2026, 7, 1, 0, 0),
      "tpep_dropoff_datetime": datetime(2026, 7, 1, 0, 10)}, "pickup outside project period"),
    ({"trip_distance": -1.0}, "negative distance"),
    ({"fare_amount": -10.0}, "negative fare or total"),
    ({"total_amount": -14.5}, "negative fare or total"),
])
def test_bad_trips_are_rejected_with_a_reason(spark, changes, reason):
    assert add_reject_reason(make_trip(spark, **changes)).first()["reject_reason"] == reason


def test_the_first_broken_rule_is_the_reason(spark):
    trip = make_trip(spark, trip_distance=-1.0, fare_amount=-10.0)
    assert add_reject_reason(trip).first()["reject_reason"] == "negative distance"


def test_a_refund_rejects_both_rows(spark):
    trips = make_trip(spark).union(make_trip(spark, fare_amount=-10.0, total_amount=-14.5))
    rows = add_reject_reason(trips).collect()
    assert [row["reject_reason"] for row in rows] == ["cancelled by a refund", "cancelled by a refund"]


def test_a_corrected_trip_is_kept_after_a_refund(spark):
    trips = (
        make_trip(spark)
        .union(make_trip(spark, fare_amount=-10.0, total_amount=-14.5))
        .union(make_trip(spark, fare_amount=8.0, total_amount=12.5))
    )
    kept = add_reject_reason(trips).filter("reject_reason IS NULL").collect()
    assert [row["total_amount"] for row in kept] == [12.5]


def test_trips_with_a_zero_total_are_not_refunds(spark):
    trip = make_trip(spark, fare_amount=0.0, total_amount=0.0)
    assert add_reject_reason(trip).first()["reject_reason"] is None


# ---------- clean_trips ----------

def test_types_and_calculated_columns(spark):
    trip = make_clean_trip(spark)
    assert trip["fare_amount"] == Decimal("10.00")
    assert trip["trip_duration_minutes"] == Decimal("15.00")
    assert str(trip["pickup_date"]) == "2026-01-05"
    assert trip["pickup_hour"] == 10


def test_unlisted_codes_become_unknown(spark):
    trip = make_clean_trip(spark, VendorID=50, RatecodeID=50, payment_type=50)
    assert (trip["vendor_id"], trip["rate_code_id"], trip["payment_type_id"]) == (-1, 99, 5)


def test_missing_codes_become_unknown(spark):
    trip = make_clean_trip(spark, VendorID=None, RatecodeID=None, payment_type=None)
    assert (trip["vendor_id"], trip["rate_code_id"], trip["payment_type_id"]) == (-1, 99, 5)


def test_flex_fare_code_is_kept(spark):
    assert make_clean_trip(spark, payment_type=0)["payment_type_id"] == 0


def test_zero_passengers_becomes_null(spark):
    assert make_clean_trip(spark, passenger_count=0)["passenger_count"] is None


def test_same_pickup_and_dropoff_time_is_kept_without_a_duration(spark):
    same_time = make_trip(spark, tpep_dropoff_datetime=GOOD_TRIP["tpep_pickup_datetime"])
    assert add_reject_reason(same_time).first()["reject_reason"] is None

    trip = make_clean_trip(spark, tpep_dropoff_datetime=GOOD_TRIP["tpep_pickup_datetime"])
    assert trip["trip_duration_minutes"] is None
    assert trip["quality_warning"] == "no duration"


# ---------- add_quality_warning ----------

def test_good_trip_has_no_warning(spark):
    assert make_clean_trip(spark)["quality_warning"] is None


@pytest.mark.parametrize("changes, warning", [
    ({"trip_distance": 0.0}, "zero distance"),
    ({"fare_amount": 0.0}, "zero fare"),
    ({"trip_distance": 100.1}, "very long distance"),
    ({"tpep_dropoff_datetime": datetime(2026, 1, 5, 13, 1)}, "very long duration"),
    ({"fare_amount": 500.01}, "very high fare"),
    ({"passenger_count": 7}, "too many passengers"),
    ({"_source_file": "yellow_tripdata_2026-02.parquet"}, "pickup not in file month"),
])
def test_doubtful_trips_get_a_warning(spark, changes, warning):
    assert make_clean_trip(spark, **changes)["quality_warning"] == warning


# ---------- zones ----------

def test_na_in_the_zone_lookup_is_replaced(spark):
    zones = spark.createDataFrame(
        [("264", "Unknown", "N/A", "N/A"), ("265", "N/A", "Outside of NYC", "N/A")],
        "LocationID string, Borough string, Zone string, service_zone string",
    )
    rows = clean_zones(zones).orderBy("location_id").collect()
    assert tuple(rows[0]) == (264, "Unknown", "Unknown", "Unknown")
    assert tuple(rows[1]) == (265, "Outside of NYC", "Outside of NYC", "Unknown")


def test_zone_names_are_joined_and_no_trip_is_lost(spark):
    zones = spark.createDataFrame(
        [(4, "Manhattan", "Alphabet City", "Yellow Zone")],
        "location_id int, borough string, zone_name string, service_zone string",
    )
    trips = clean_trips(add_trip_id(make_trip(spark, PULocationID=4, DOLocationID=999)))
    rows = add_zone_names(trips, zones).collect()
    assert len(rows) == 1
    assert (rows[0]["pickup_location_id"], rows[0]["pickup_zone"]) == (4, "Alphabet City")
    assert (rows[0]["dropoff_location_id"], rows[0]["dropoff_zone"]) == (264, "Unknown")


# ---------- stop_if_problems ----------

def test_checks_pass_when_every_count_is_zero(spark):
    stop_if_problems(spark.createDataFrame([("a", 0)], "check_name string, problem_count bigint"))


@pytest.mark.parametrize("problem_count", [1, -1, None])
def test_checks_stop_the_job_when_there_is_a_problem(spark, problem_count):
    results = spark.createDataFrame([("a", 0), ("b", problem_count)], "check_name string, problem_count bigint")
    with pytest.raises(Exception, match="1 data quality check"):
        stop_if_problems(results)

"""Silver cleaning functions. Each one takes a DataFrame and returns a new DataFrame.

They are kept out of the notebook so that pytest can test them on small made-up data.
"""

from pyspark.sql import functions as F

# The project covers January to June 2026. PERIOD_END is the first day after it.
PERIOD_START = "2026-01-01"
PERIOD_END = "2026-07-01"

# Every column that comes from the TLC files.
SOURCE_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee",
    "cbd_congestion_fee", "request_source",
]


def add_trip_id(trips):
    """Add trip_id, because TLC gives no ID. It is a hash of every source column.

    Two rows get the same trip_id only if all their source values are the same.
    concat_ws skips NULLs, so NULL is replaced with text to keep each value in its place.
    """
    values = [F.coalesce(F.col(name).cast("string"), F.lit("NULL")) for name in SOURCE_COLUMNS]
    return trips.withColumn("trip_id", F.sha2(F.concat_ws("|", *values), 256))


def add_reject_reason(trips):
    """Add reject_reason: the first rule that the row breaks, or NULL for a good row."""
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    return trips.withColumn(
        "reject_reason",
        F.when(pickup.isNull() | dropoff.isNull(), "missing pickup or dropoff time")
        .when(dropoff <= pickup, "dropoff is not after pickup")
        .when((pickup < PERIOD_START) | (pickup >= PERIOD_END), "pickup outside project period")
        .when(F.col("trip_distance") < 0, "negative distance")
        .when((F.col("fare_amount") < 0) | (F.col("total_amount") < 0), "negative fare or total"),
    )


def clean_trips(trips):
    """Rename columns, cast types and replace codes that are not in the TLC data dictionary."""
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    vendor = F.col("VendorID")
    rate_code = F.col("RatecodeID")
    payment = F.col("payment_type")
    passengers = F.col("passenger_count")
    money = "decimal(10,2)"

    return trips.select(
        "trip_id",
        F.when(vendor.isin(1, 2, 6, 7), vendor).otherwise(-1).cast("int").alias("vendor_id"),
        pickup.alias("pickup_datetime"),
        dropoff.alias("dropoff_datetime"),
        F.to_date(pickup).alias("pickup_date"),
        F.hour(pickup).alias("pickup_hour"),
        (F.expr("timestampdiff(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime)") / 60)
        .cast("decimal(10,2)").alias("trip_duration_minutes"),
        # With no otherwise(), a count of 0 becomes NULL.
        F.when(passengers > 0, passengers).cast("int").alias("passenger_count"),
        F.col("trip_distance").alias("trip_distance_miles"),
        F.when(rate_code.isin(1, 2, 3, 4, 5, 6), rate_code).otherwise(99).cast("int").alias("rate_code_id"),
        "store_and_fwd_flag",
        F.col("PULocationID").cast("int").alias("pickup_location_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_location_id"),
        F.when(payment.isin(0, 1, 2, 3, 4, 6), payment).otherwise(5).cast("int").alias("payment_type_id"),
        F.col("fare_amount").cast(money).alias("fare_amount"),
        F.col("extra").cast(money).alias("extra"),
        F.col("mta_tax").cast(money).alias("mta_tax"),
        F.col("tip_amount").cast(money).alias("tip_amount"),
        F.col("tolls_amount").cast(money).alias("tolls_amount"),
        F.col("improvement_surcharge").cast(money).alias("improvement_surcharge"),
        F.col("total_amount").cast(money).alias("total_amount"),
        F.col("congestion_surcharge").cast(money).alias("congestion_surcharge"),
        F.col("Airport_fee").cast(money).alias("airport_fee"),
        F.col("cbd_congestion_fee").cast(money).alias("cbd_congestion_fee"),
        "request_source",
        F.col("_source_file").alias("source_file"),
    )


def add_quality_warning(trips):
    """Add quality_warning to rows we keep but do not fully trust. NULL means no warning."""
    # A missing amount counts as 0.
    sum_of_parts = F.expr("""
        coalesce(fare_amount, 0) + coalesce(extra, 0) + coalesce(mta_tax, 0)
        + coalesce(tip_amount, 0) + coalesce(tolls_amount, 0) + coalesce(improvement_surcharge, 0)
        + coalesce(congestion_surcharge, 0) + coalesce(airport_fee, 0) + coalesce(cbd_congestion_fee, 0)
    """)
    # Takes "2026-01" out of "yellow_tripdata_2026-01.parquet".
    file_month = F.substring("source_file", 17, 7)

    return trips.withColumn(
        "quality_warning",
        F.when(F.col("trip_distance_miles") == 0, "zero distance")
        .when(F.col("fare_amount") == 0, "zero fare")
        .when(F.abs(F.col("total_amount") - sum_of_parts) > 0.01, "total does not equal its parts")
        .when(F.date_format("pickup_datetime", "yyyy-MM") != file_month, "pickup not in file month"),
    )


def clean_zones(zones):
    """Cast the zone ID and replace the text "N/A" with readable names."""
    return zones.select(
        F.col("LocationID").cast("int").alias("location_id"),
        F.when(F.col("Borough") == "N/A", "Outside of NYC").otherwise(F.col("Borough")).alias("borough"),
        F.when(F.col("Zone") == "N/A", "Unknown").otherwise(F.col("Zone")).alias("zone_name"),
        F.when(F.col("service_zone") == "N/A", "Unknown").otherwise(F.col("service_zone")).alias("service_zone"),
    )


def add_zone_names(trips, zones):
    """Join the zone lookup twice: once for the pickup zone and once for the dropoff zone.

    These are left joins, so a trip is never lost. An ID that is not in the lookup becomes 264 (Unknown).
    """
    pickup_zones = zones.select(
        F.col("location_id").alias("pickup_location_id"),
        F.col("location_id").alias("pickup_match"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone_name").alias("pickup_zone"),
    )
    dropoff_zones = zones.select(
        F.col("location_id").alias("dropoff_location_id"),
        F.col("location_id").alias("dropoff_match"),
        F.col("borough").alias("dropoff_borough"),
        F.col("zone_name").alias("dropoff_zone"),
    )

    joined = (
        trips
        .join(pickup_zones, "pickup_location_id", "left")
        .join(dropoff_zones, "dropoff_location_id", "left")
    )

    return (
        joined
        .withColumn("pickup_location_id", F.coalesce("pickup_match", F.lit(264)))
        .withColumn("dropoff_location_id", F.coalesce("dropoff_match", F.lit(264)))
        .fillna("Unknown", ["pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone"])
        .drop("pickup_match", "dropoff_match")
    )

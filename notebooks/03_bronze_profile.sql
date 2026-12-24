-- Databricks notebook source
-- 03_bronze_profile: measure the problems in bronze before writing any cleaning rules.
-- This notebook only reads data. Run it after all six files are loaded.
-- Paste the result of each check, with its number, into docs/profiling_results.md.

-- Check 1: rows and pickup dates per file.
-- outside_file_month counts pickups that are not in the month named in the file.
-- SUBSTRING takes "2026-01" out of "yellow_tripdata_2026-01.parquet".
SELECT
  _source_file,
  COUNT(*) AS total_rows,
  MIN(tpep_pickup_datetime) AS first_pickup,
  MAX(tpep_pickup_datetime) AS last_pickup,
  COUNT_IF(DATE_FORMAT(tpep_pickup_datetime, 'yyyy-MM') <> SUBSTRING(_source_file, 17, 7)) AS outside_file_month
FROM workspace.bronze.yellow_trips_raw
GROUP BY _source_file
ORDER BY _source_file;

-- COMMAND ----------

-- Check 2: NULLs in each column. COUNT_IF counts the rows where the condition is true.
SELECT
  COUNT(*) AS total_rows,
  COUNT_IF(VendorID IS NULL) AS vendor_id,
  COUNT_IF(tpep_pickup_datetime IS NULL) AS pickup_datetime,
  COUNT_IF(tpep_dropoff_datetime IS NULL) AS dropoff_datetime,
  COUNT_IF(passenger_count IS NULL) AS passenger_count,
  COUNT_IF(trip_distance IS NULL) AS trip_distance,
  COUNT_IF(RatecodeID IS NULL) AS rate_code_id,
  COUNT_IF(store_and_fwd_flag IS NULL) AS store_and_fwd_flag,
  COUNT_IF(PULocationID IS NULL) AS pickup_location_id,
  COUNT_IF(DOLocationID IS NULL) AS dropoff_location_id,
  COUNT_IF(payment_type IS NULL) AS payment_type,
  COUNT_IF(fare_amount IS NULL) AS fare_amount,
  COUNT_IF(extra IS NULL) AS extra,
  COUNT_IF(mta_tax IS NULL) AS mta_tax,
  COUNT_IF(tip_amount IS NULL) AS tip_amount,
  COUNT_IF(tolls_amount IS NULL) AS tolls_amount,
  COUNT_IF(improvement_surcharge IS NULL) AS improvement_surcharge,
  COUNT_IF(total_amount IS NULL) AS total_amount,
  COUNT_IF(congestion_surcharge IS NULL) AS congestion_surcharge,
  COUNT_IF(Airport_fee IS NULL) AS airport_fee,
  COUNT_IF(cbd_congestion_fee IS NULL) AS cbd_congestion_fee
FROM workspace.bronze.yellow_trips_raw;

-- COMMAND ----------

-- Check 3: do the NULLs belong to one kind of trip?
-- payment_type 0 is a Flex Fare trip.
SELECT
  payment_type,
  COUNT(*) AS total_rows,
  COUNT_IF(passenger_count IS NULL) AS null_passenger_count,
  COUNT_IF(RatecodeID IS NULL) AS null_rate_code,
  COUNT_IF(store_and_fwd_flag IS NULL) AS null_store_flag,
  COUNT_IF(congestion_surcharge IS NULL) AS null_congestion_surcharge,
  COUNT_IF(Airport_fee IS NULL) AS null_airport_fee
FROM workspace.bronze.yellow_trips_raw
GROUP BY payment_type
ORDER BY payment_type;

-- COMMAND ----------

-- Check 4a: exact duplicates, where every source column is the same.
-- Each group is one distinct row. extra_rows is how many rows we would remove.
WITH row_groups AS (
  SELECT COUNT(*) AS copies
  FROM workspace.bronze.yellow_trips_raw
  GROUP BY
    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance,
    RatecodeID, store_and_fwd_flag, PULocationID, DOLocationID, payment_type,
    fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge,
    total_amount, congestion_surcharge, Airport_fee, cbd_congestion_fee, request_source
)
SELECT
  SUM(copies) AS total_rows,
  COUNT(*) AS distinct_rows,
  SUM(copies) - COUNT(*) AS extra_rows,
  MAX(copies) AS most_copies
FROM row_groups;

-- COMMAND ----------

-- Check 4b: rows with the same vendor, times and zones, even if other columns differ.
-- MERGE in silver needs columns that identify one trip. This shows if these five are enough.
WITH trip_groups AS (
  SELECT
    COUNT(*) AS copies,
    COUNT_IF(total_amount < 0) AS negative_rows
  FROM workspace.bronze.yellow_trips_raw
  GROUP BY VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID
)
SELECT
  copies,
  COUNT(*) AS number_of_groups,
  COUNT_IF(negative_rows > 0) AS groups_with_a_negative_total
FROM trip_groups
GROUP BY copies
ORDER BY copies;

-- COMMAND ----------

-- Check 5a: negative and zero amounts, by payment type.
SELECT
  payment_type,
  COUNT(*) AS total_rows,
  COUNT_IF(fare_amount < 0) AS negative_fare,
  COUNT_IF(total_amount < 0) AS negative_total,
  COUNT_IF(fare_amount < 0 AND total_amount >= 0) AS negative_fare_only,
  COUNT_IF(fare_amount = 0) AS zero_fare,
  ROUND(SUM(CASE WHEN total_amount < 0 THEN total_amount ELSE 0 END), 2) AS sum_of_negative_totals
FROM workspace.bronze.yellow_trips_raw
GROUP BY payment_type
ORDER BY payment_type;

-- COMMAND ----------

-- Check 5b: are the negative rows refunds?
-- A refund should have a matching row: same trip, with the opposite total.
WITH negative_rows AS (
  SELECT * FROM workspace.bronze.yellow_trips_raw WHERE total_amount < 0
)
SELECT 'all negative rows' AS measure, COUNT(*) AS total_rows
FROM negative_rows
UNION ALL
SELECT 'negative rows with a matching positive row', COUNT(*)
FROM negative_rows
WHERE EXISTS (
  SELECT 1
  FROM workspace.bronze.yellow_trips_raw AS original
  WHERE original.VendorID = negative_rows.VendorID
    AND original.tpep_pickup_datetime = negative_rows.tpep_pickup_datetime
    AND original.tpep_dropoff_datetime = negative_rows.tpep_dropoff_datetime
    AND original.PULocationID = negative_rows.PULocationID
    AND original.DOLocationID = negative_rows.DOLocationID
    AND original.total_amount = -negative_rows.total_amount
);

-- COMMAND ----------

-- Check 6: impossible dates and trip durations.
WITH durations AS (
  SELECT
    tpep_pickup_datetime AS pickup,
    tpep_dropoff_datetime AS dropoff,
    TIMESTAMPDIFF(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) / 60 AS minutes
  FROM workspace.bronze.yellow_trips_raw
)
SELECT
  COUNT_IF(pickup < '2026-01-01' OR pickup >= '2026-07-01') AS pickup_outside_period,
  COUNT_IF(dropoff < pickup) AS dropoff_before_pickup,
  COUNT_IF(dropoff = pickup) AS dropoff_equals_pickup,
  COUNT_IF(minutes > 0 AND minutes < 1) AS under_1_minute,
  COUNT_IF(minutes > 180) AS over_3_hours,
  COUNT_IF(minutes > 720) AS over_12_hours,
  COUNT_IF(minutes > 1440) AS over_24_hours,
  MAX(minutes) AS longest_minutes
FROM durations;

-- COMMAND ----------

-- Check 7: zero, negative and very long distances.
SELECT
  COUNT_IF(trip_distance < 0) AS negative_distance,
  COUNT_IF(trip_distance = 0) AS zero_distance,
  COUNT_IF(trip_distance = 0 AND fare_amount > 0) AS zero_distance_with_fare,
  COUNT_IF(trip_distance = 0 AND PULocationID <> DOLocationID) AS zero_distance_different_zones,
  COUNT_IF(trip_distance > 50) AS over_50_miles,
  COUNT_IF(trip_distance > 100) AS over_100_miles,
  MAX(trip_distance) AS longest_miles
FROM workspace.bronze.yellow_trips_raw;

-- COMMAND ----------

-- Check 8: the spread of values, used to choose limits.
-- p50 is the middle value. p999 means 99.9% of rows are at or below that value.
WITH trip_values AS (
  SELECT 'fare_amount' AS column_name, fare_amount AS amount FROM workspace.bronze.yellow_trips_raw
  UNION ALL
  SELECT 'total_amount', total_amount FROM workspace.bronze.yellow_trips_raw
  UNION ALL
  SELECT 'trip_distance', trip_distance FROM workspace.bronze.yellow_trips_raw
  UNION ALL
  SELECT 'minutes', TIMESTAMPDIFF(SECOND, tpep_pickup_datetime, tpep_dropoff_datetime) / 60 FROM workspace.bronze.yellow_trips_raw
)
SELECT
  column_name,
  MIN(amount) AS smallest,
  PERCENTILE_APPROX(amount, 0.01) AS p01,
  PERCENTILE_APPROX(amount, 0.5) AS p50,
  PERCENTILE_APPROX(amount, 0.99) AS p99,
  PERCENTILE_APPROX(amount, 0.999) AS p999,
  MAX(amount) AS largest
FROM trip_values
GROUP BY column_name
ORDER BY column_name;

-- COMMAND ----------

-- Check 9: every code that appears, to compare with the TLC data dictionary.
SELECT 'VendorID' AS column_name, CAST(VendorID AS STRING) AS code, COUNT(*) AS total_rows
FROM workspace.bronze.yellow_trips_raw GROUP BY VendorID
UNION ALL
SELECT 'RatecodeID', CAST(RatecodeID AS STRING), COUNT(*)
FROM workspace.bronze.yellow_trips_raw GROUP BY RatecodeID
UNION ALL
SELECT 'passenger_count', CAST(passenger_count AS STRING), COUNT(*)
FROM workspace.bronze.yellow_trips_raw GROUP BY passenger_count
UNION ALL
SELECT 'store_and_fwd_flag', store_and_fwd_flag, COUNT(*)
FROM workspace.bronze.yellow_trips_raw GROUP BY store_and_fwd_flag
ORDER BY column_name, code;

-- COMMAND ----------

-- Check 10: zone IDs that are missing from the lookup, and the two "unknown" zones.
SELECT
  COUNT_IF(pickup_zone.LocationID IS NULL) AS pickup_not_in_lookup,
  COUNT_IF(dropoff_zone.LocationID IS NULL) AS dropoff_not_in_lookup,
  COUNT_IF(trips.PULocationID IN (264, 265)) AS pickup_264_or_265,
  COUNT_IF(trips.DOLocationID IN (264, 265)) AS dropoff_264_or_265
FROM workspace.bronze.yellow_trips_raw AS trips
LEFT JOIN workspace.bronze.taxi_zones_raw AS pickup_zone
  ON trips.PULocationID = CAST(pickup_zone.LocationID AS INT)
LEFT JOIN workspace.bronze.taxi_zones_raw AS dropoff_zone
  ON trips.DOLocationID = CAST(dropoff_zone.LocationID AS INT);

-- COMMAND ----------

-- Check 11: does total_amount equal the sum of its nine parts?
-- COALESCE treats a missing amount as 0. A difference of 0 means the total adds up.
WITH differences AS (
  SELECT
    ROUND(
      total_amount - (
        COALESCE(fare_amount, 0) + COALESCE(extra, 0) + COALESCE(mta_tax, 0)
        + COALESCE(tip_amount, 0) + COALESCE(tolls_amount, 0) + COALESCE(improvement_surcharge, 0)
        + COALESCE(congestion_surcharge, 0) + COALESCE(Airport_fee, 0) + COALESCE(cbd_congestion_fee, 0)
      ), 2) AS difference
  FROM workspace.bronze.yellow_trips_raw
)
SELECT difference, COUNT(*) AS total_rows
FROM differences
GROUP BY difference
ORDER BY total_rows DESC
LIMIT 15;

-- COMMAND ----------

-- Check 12: which vendor sends the same time for pickup and dropoff?
-- If these trips have a distance and a fare, they are real trips with a missing dropoff time.
SELECT
  VendorID,
  COUNT(*) AS total_rows,
  COUNT_IF(tpep_dropoff_datetime = tpep_pickup_datetime) AS same_time,
  COUNT_IF(tpep_dropoff_datetime = tpep_pickup_datetime AND trip_distance > 0) AS same_time_with_distance
FROM workspace.bronze.yellow_trips_raw
GROUP BY VendorID
ORDER BY VendorID;

-- COMMAND ----------

-- Check 13: does "extra" already include the three surcharges for some vendors?
-- If so, the total matches only when the surcharges are left out of the sum.
WITH sums AS (
  SELECT
    VendorID,
    payment_type = 0 AS is_flex_fare,
    total_amount,
    fare_amount + extra + mta_tax + tip_amount + tolls_amount + improvement_surcharge AS basic_sum,
    COALESCE(congestion_surcharge, 0) + COALESCE(Airport_fee, 0) + COALESCE(cbd_congestion_fee, 0) AS surcharges
  FROM workspace.bronze.yellow_trips_raw
)
SELECT
  VendorID,
  is_flex_fare,
  COUNT(*) AS total_rows,
  COUNT_IF(ROUND(total_amount - basic_sum - surcharges, 2) = 0) AS matches_with_surcharges,
  COUNT_IF(ROUND(total_amount - basic_sum, 2) = 0) AS matches_without_surcharges
FROM sums
GROUP BY VendorID, is_flex_fare
ORDER BY VendorID, is_flex_fare;

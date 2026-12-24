-- Databricks notebook source
-- 06_gold_fact: build the fact table. One row is one valid taxi trip.
-- No joins are needed, because silver already holds the clean key columns.
CREATE OR REPLACE TABLE workspace.gold.fact_trips AS
SELECT
  -- Keys to the dimensions
  pickup_date,            -- dim_date.date_key
  pickup_location_id,     -- dim_zone.location_id
  dropoff_location_id,    -- dim_zone.location_id
  payment_type_id,        -- dim_payment.payment_type_id

  -- Trip details
  pickup_datetime,
  dropoff_datetime,
  pickup_hour,
  quality_warning,

  -- Trip measures
  passenger_count,
  trip_distance_miles,
  trip_duration_minutes,

  -- Money measures
  fare_amount,
  extra,
  mta_tax,
  tip_amount,
  tolls_amount,
  improvement_surcharge,
  congestion_surcharge,
  airport_fee,
  cbd_congestion_fee,
  total_amount
FROM workspace.silver.yellow_trips;

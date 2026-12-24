-- Databricks notebook source
-- 08_business_queries: five business questions answered from the star schema.
-- "Revenue" here means total_amount: everything the passenger was charged,
-- including taxes, tolls and card tips. It is not the driver's or the company's income.

-- Question 1: How do trips and revenue change from day to day?
-- Starting from dim_date keeps every day, even a day with no trips.
-- The window function averages each day with the 6 days before it, to smooth out weekends.
-- The first 6 days have fewer days to average.
WITH daily AS (
  SELECT
    dates.date_key,
    COUNT(trips.pickup_date) AS total_trips,
    COALESCE(SUM(trips.total_amount), 0) AS revenue
  FROM workspace.gold.dim_date AS dates
  LEFT JOIN workspace.gold.fact_trips AS trips ON trips.pickup_date = dates.date_key
  GROUP BY dates.date_key
)
SELECT
  date_key,
  total_trips,
  revenue,
  ROUND(AVG(revenue) OVER (ORDER BY date_key ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS revenue_7_day_average
FROM daily
ORDER BY date_key;

-- COMMAND ----------

-- Question 2: Which 10 pickup zones earn the most, and what share of all revenue is that?
-- SUM(SUM(...)) OVER () adds up the revenue of every zone, before LIMIT keeps the top 10.
-- The ID is part of the label because some zone names are used by more than one zone.
SELECT
  CONCAT(zones.zone_name, ' (', zones.location_id, ')') AS pickup_zone,
  zones.borough,
  COUNT(*) AS total_trips,
  SUM(trips.total_amount) AS revenue,
  ROUND(100 * SUM(trips.total_amount) / SUM(SUM(trips.total_amount)) OVER (), 2) AS percent_of_revenue
FROM workspace.gold.fact_trips AS trips
JOIN workspace.gold.dim_zone AS zones ON trips.pickup_location_id = zones.location_id
GROUP BY zones.location_id, zones.zone_name, zones.borough
ORDER BY revenue DESC
LIMIT 10;

-- COMMAND ----------

-- Question 3: When is demand highest during the week?
-- First count the trips in each hour of each date, then average them by weekday.
WITH hourly AS (
  SELECT pickup_date, pickup_hour, COUNT(*) AS total_trips
  FROM workspace.gold.fact_trips
  GROUP BY pickup_date, pickup_hour
)
SELECT
  dates.day_of_week,
  dates.day_name,
  hourly.pickup_hour,
  ROUND(AVG(hourly.total_trips), 0) AS average_trips
FROM hourly
JOIN workspace.gold.dim_date AS dates ON hourly.pickup_date = dates.date_key
GROUP BY dates.day_of_week, dates.day_name, hourly.pickup_hour
ORDER BY dates.day_of_week, hourly.pickup_hour;

-- COMMAND ----------

-- Question 4: How do passengers pay, and how well do card users tip?
-- TLC does not record cash tips, so the tip percentage is shown for credit cards only.
SELECT
  payments.payment_type_name,
  COUNT(*) AS total_trips,
  ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS percent_of_trips,
  ROUND(AVG(trips.total_amount), 2) AS average_total,
  CASE
    WHEN payments.payment_type_name = 'Credit card'
    THEN ROUND(100 * SUM(trips.tip_amount) / SUM(trips.fare_amount), 2)
  END AS tip_percent_of_fare
FROM workspace.gold.fact_trips AS trips
JOIN workspace.gold.dim_payment AS payments ON trips.payment_type_id = payments.payment_type_id
GROUP BY payments.payment_type_name
ORDER BY total_trips DESC;

-- COMMAND ----------

-- Question 5: What are the 3 most popular dropoff zones for each pickup borough?
-- dim_zone is joined twice: once as the pickup zone and once as the dropoff zone.
-- ROW_NUMBER restarts at 1 for each borough. The ID breaks ties, so the result is always the same.
WITH dropoffs AS (
  SELECT
    pickup_zone.borough AS pickup_borough,
    dropoff_zone.location_id AS dropoff_location_id,
    CONCAT(dropoff_zone.zone_name, ' (', dropoff_zone.location_id, ')') AS dropoff_zone,
    COUNT(*) AS total_trips
  FROM workspace.gold.fact_trips AS trips
  JOIN workspace.gold.dim_zone AS pickup_zone ON trips.pickup_location_id = pickup_zone.location_id
  JOIN workspace.gold.dim_zone AS dropoff_zone ON trips.dropoff_location_id = dropoff_zone.location_id
  GROUP BY pickup_zone.borough, dropoff_zone.location_id, dropoff_zone.zone_name
),
ranked AS (
  SELECT
    pickup_borough,
    dropoff_zone,
    total_trips,
    ROW_NUMBER() OVER (PARTITION BY pickup_borough ORDER BY total_trips DESC, dropoff_location_id) AS popularity_rank
  FROM dropoffs
)
SELECT pickup_borough, popularity_rank, dropoff_zone, total_trips
FROM ranked
WHERE popularity_rank <= 3
ORDER BY pickup_borough, popularity_rank;

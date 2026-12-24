-- Databricks notebook source
-- 05_gold_dimensions: build the three dimension tables of the star schema.
-- CREATE OR REPLACE rebuilds each table, so this notebook is safe to run again.

-- dim_zone: one row per taxi zone.
-- The fact table uses it twice: once for the pickup zone and once for the dropoff zone.
CREATE OR REPLACE TABLE workspace.gold.dim_zone AS
SELECT
  location_id,
  borough,
  zone_name,
  service_zone
FROM workspace.silver.taxi_zones;

-- COMMAND ----------

-- dim_date: one row per day of the project period.
-- SEQUENCE makes a list of dates and EXPLODE turns the list into rows.
-- To load later months, change the end date here.
CREATE OR REPLACE TABLE workspace.gold.dim_date AS
WITH days AS (
  SELECT EXPLODE(SEQUENCE(DATE'2026-01-01', DATE'2026-06-30', INTERVAL 1 DAY)) AS date_key
)
SELECT
  date_key,
  YEAR(date_key) AS year,
  MONTH(date_key) AS month,
  DATE_FORMAT(date_key, 'MMMM') AS month_name,
  DAY(date_key) AS day_of_month,
  DAYOFWEEK(date_key) AS day_of_week,              -- 1 = Sunday, 7 = Saturday
  DATE_FORMAT(date_key, 'EEEE') AS day_name,
  DAYOFWEEK(date_key) IN (1, 7) AS is_weekend
FROM days;

-- COMMAND ----------

-- dim_payment: the payment codes from the TLC data dictionary (5 November 2026).
CREATE OR REPLACE TABLE workspace.gold.dim_payment AS
SELECT payment_type_id, payment_type_name
FROM VALUES
  (0, 'Flex Fare'),
  (1, 'Credit card'),
  (2, 'Cash'),
  (3, 'No charge'),
  (4, 'Dispute'),
  (5, 'Unknown'),
  (6, 'Voided trip')
AS codes(payment_type_id, payment_type_name);

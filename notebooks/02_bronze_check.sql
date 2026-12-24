-- Databricks notebook source
-- 02_bronze_check: check the bronze load. This notebook only reads data.

-- Check 1: did running the load twice add duplicate rows?
-- Run this after the first load and again after the second load.
-- It compares the rows in each file with the rows in bronze for that file.
-- If a file had been loaded twice, rows_in_bronze would be double rows_in_file
-- and times_loaded would be 2. Every row of the result should say OK.
WITH files AS (
  SELECT _metadata.file_name AS file_name, COUNT(*) AS rows_in_file
  FROM read_files('/Volumes/workspace/bronze/landing/yellow_tripdata/', format => 'parquet')
  GROUP BY _metadata.file_name
),
bronze AS (
  SELECT
    _source_file AS file_name,
    COUNT(*) AS rows_in_bronze,
    COUNT(DISTINCT _ingested_at) AS times_loaded
  FROM workspace.bronze.yellow_trips_raw
  GROUP BY _source_file
)
SELECT
  COALESCE(files.file_name, bronze.file_name) AS file_name,
  rows_in_file,
  rows_in_bronze,
  times_loaded,
  CASE WHEN rows_in_file = rows_in_bronze AND times_loaded = 1 THEN 'OK' ELSE 'PROBLEM' END AS result
FROM files
FULL OUTER JOIN bronze ON files.file_name = bronze.file_name
ORDER BY file_name;

-- COMMAND ----------

-- Check 2: were the schema differences handled?
-- rows_with_request_source should be 0 for January to May, because those files do not have the column.
-- rescued_rows counts rows with a value that did not fit the schema. It should be 0.
SELECT
  _source_file,
  COUNT(*) AS total_rows,
  COUNT(request_source) AS rows_with_request_source,
  COUNT(_rescued_data) AS rescued_rows
FROM workspace.bronze.yellow_trips_raw
GROUP BY _source_file
ORDER BY _source_file;

-- COMMAND ----------

-- Check 3: the column names and types. Note the type of the two tpep_ timestamp columns.
DESCRIBE TABLE workspace.bronze.yellow_trips_raw;

-- COMMAND ----------

-- Check 4: every write to the table. operationMetrics shows the rows written each time.
DESCRIBE HISTORY workspace.bronze.yellow_trips_raw;

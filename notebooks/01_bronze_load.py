# Databricks notebook source
# 01_bronze_load: load new monthly Parquet files into bronze.yellow_trips_raw.
#
# If a file has a new column, the first run stops with UnknownFieldException.
# This is expected: Auto Loader has saved the new column. Run the whole notebook again.

from pyspark.sql.functions import col, current_timestamp

from quality import stop_if_problems

# COMMAND ----------

source_path = "/Volumes/workspace/bronze/landing/yellow_tripdata/"
checkpoint_path = "/Volumes/workspace/bronze/checkpoints/yellow_trips_raw/"
target_table = "workspace.bronze.yellow_trips_raw"

# COMMAND ----------

# Read only the files that have not been loaded before.
# "cloudFiles" is the format name for Auto Loader.
# schemaLocation is where Auto Loader saves the column names and types it finds.
# addNewColumns adds a new column to that saved schema when a file has one.
raw_trips = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", checkpoint_path)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(source_path)
)

# COMMAND ----------

# Record where each row came from and when it was loaded.
bronze_trips = (
    raw_trips
    .withColumn("_source_file", col("_metadata.file_name"))
    .withColumn("_ingested_at", current_timestamp())
)

# COMMAND ----------

# Append the new rows to the Delta table. The table is created on the first run.
# checkpointLocation remembers which files are done, so a second run skips them.
# mergeSchema lets the Delta table accept a new column.
# availableNow loads everything that is waiting, then stops.
query = (
    bronze_trips.writeStream
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable(target_table)
)

# Wait for the load to finish, and show the error here if it fails.
query.awaitTermination()

# COMMAND ----------

# Load the zone lookup. It is one tiny file, so replace the whole table each time.
# Without inferSchema, Spark reads every CSV column as a string, which is what bronze wants.
zones = (
    spark.read
    .option("header", "true")
    .csv("/Volumes/workspace/bronze/landing/taxi_zone_lookup/taxi_zone_lookup.csv")
    .withColumn("_source_file", col("_metadata.file_name"))
    .withColumn("_ingested_at", current_timestamp())
)

zones.write.mode("overwrite").saveAsTable("workspace.bronze.taxi_zones_raw")

# COMMAND ----------

# Data quality checks. Every problem_count must be 0, or the job stops here, before silver.
# Check 1 compares the rows in each file with the rows in bronze for that file.
stop_if_problems(spark.sql("""
    WITH files AS (
        SELECT _metadata.file_name AS file_name, COUNT(*) AS rows_in_file
        FROM read_files('/Volumes/workspace/bronze/landing/yellow_tripdata/', format => 'parquet')
        GROUP BY _metadata.file_name
    ),
    bronze AS (
        SELECT _source_file AS file_name, COUNT(*) AS rows_in_bronze
        FROM workspace.bronze.yellow_trips_raw
        GROUP BY _source_file
    )
    SELECT '1. files missing from bronze or loaded twice' AS check_name, COUNT(*) AS problem_count
    FROM files
    FULL OUTER JOIN bronze ON files.file_name = bronze.file_name
    WHERE rows_in_file IS NULL OR rows_in_bronze IS NULL OR rows_in_file <> rows_in_bronze

    UNION ALL
    SELECT '2. rows with values that did not fit the schema', COUNT(_rescued_data)
    FROM workspace.bronze.yellow_trips_raw

    UNION ALL
    SELECT '3. zone lookup has no rows', CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END
    FROM workspace.bronze.taxi_zones_raw

    UNION ALL
    SELECT '4. repeated zone IDs', COUNT(*) - COUNT(DISTINCT LocationID)
    FROM workspace.bronze.taxi_zones_raw

    ORDER BY check_name
"""))

# Databricks notebook source
# 04_silver: clean the bronze trips. Good rows go to silver.yellow_trips and
# bad rows go to silver.yellow_trips_rejected with the reason.
#
# Load all six monthly files into bronze first.
# MERGE only adds new trips. If you change a cleaning rule, drop both
# silver trip tables and run this notebook again, so old rows follow the new rule.

from quality import stop_if_problems
from transformations import (
    add_quality_warning,
    add_reject_reason,
    add_trip_id,
    add_zone_names,
    clean_trips,
    clean_zones,
)

# COMMAND ----------

# Zone lookup: a tiny table, so replace it each time.
zones = clean_zones(spark.table("workspace.bronze.taxi_zones_raw"))
zones.write.mode("overwrite").saveAsTable("workspace.silver.taxi_zones")

# COMMAND ----------

# Give each trip an ID, then keep one copy of each exact duplicate.
unique_trips = (
    add_trip_id(spark.table("workspace.bronze.yellow_trips_raw"))
    .dropDuplicates(["trip_id"])
)

# Split the trips into bad rows and good rows.
checked_trips = add_reject_reason(unique_trips)
rejected_trips = checked_trips.filter("reject_reason IS NOT NULL")
valid_trips = checked_trips.filter("reject_reason IS NULL").drop("reject_reason")

# Clean the good rows and join the zone lookup.
silver_trips = add_zone_names(
    add_quality_warning(clean_trips(valid_trips)),
    spark.table("workspace.silver.taxi_zones"),
)

# COMMAND ----------

# On the first run, create both tables with the right columns and no rows.
# "ignore" means: do nothing if the table already exists.
silver_trips.limit(0).write.mode("ignore").saveAsTable("workspace.silver.yellow_trips")
rejected_trips.limit(0).write.mode("ignore").saveAsTable("workspace.silver.yellow_trips_rejected")

# Temporary views let the SQL below use the DataFrames by name.
silver_trips.createOrReplaceTempView("new_silver_trips")
rejected_trips.createOrReplaceTempView("new_rejected_trips")

# COMMAND ----------

# MERGE adds only the trips that are not in the table yet, so a rerun adds nothing.
spark.sql("""
    MERGE INTO workspace.silver.yellow_trips AS target
    USING new_silver_trips AS source
    ON target.trip_id = source.trip_id
    WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

spark.sql("""
    MERGE INTO workspace.silver.yellow_trips_rejected AS target
    USING new_rejected_trips AS source
    ON target.trip_id = source.trip_id
    WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# Data quality checks. Every problem_count must be 0, or the job stops here, before gold.
unique_trips.createOrReplaceTempView("unique_trips")

stop_if_problems(spark.sql("""
    SELECT '1. silver has no rows' AS check_name,
           CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS problem_count
    FROM workspace.silver.yellow_trips

    UNION ALL
    SELECT '2. trips lost or added between bronze and silver',
           ABS((SELECT COUNT(*) FROM unique_trips)
             - (SELECT COUNT(*) FROM workspace.silver.yellow_trips)
             - (SELECT COUNT(*) FROM workspace.silver.yellow_trips_rejected))

    UNION ALL
    SELECT '3. repeated trip_id in silver', COUNT(*) - COUNT(DISTINCT trip_id)
    FROM workspace.silver.yellow_trips

    UNION ALL
    SELECT '4. trips in both silver and rejected', COUNT(*)
    FROM workspace.silver.yellow_trips AS good
    JOIN workspace.silver.yellow_trips_rejected AS bad ON good.trip_id = bad.trip_id

    UNION ALL
    SELECT '5. impossible trips in silver', COUNT(*)
    FROM workspace.silver.yellow_trips
    WHERE dropoff_datetime < pickup_datetime
       OR trip_distance_miles < 0
       OR fare_amount < 0
       OR total_amount < 0

    ORDER BY check_name
"""))

# COMMAND ----------

# How many rows were rejected, and why?
display(spark.sql("""
    SELECT reject_reason, COUNT(*) AS total_rows
    FROM workspace.silver.yellow_trips_rejected
    GROUP BY reject_reason
    ORDER BY total_rows DESC
"""))

# COMMAND ----------

# How many rows were kept with a warning? NULL means no warning.
display(spark.sql("""
    SELECT quality_warning, COUNT(*) AS total_rows
    FROM workspace.silver.yellow_trips
    GROUP BY quality_warning
    ORDER BY total_rows DESC
"""))

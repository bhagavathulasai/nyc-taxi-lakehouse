# Databricks notebook source
# 07_checks: check the star schema. Every problem_count must be 0, or the job fails.
# Databricks does not enforce primary or foreign keys, so we test them here.

from quality import stop_if_problems

# COMMAND ----------

# Checks 1 to 3: gold has rows, and nothing was lost after silver.
# Checks 4 to 6: each dimension key appears only once.
# Checks 7 to 10: every key in the fact table exists in its dimension.
# LEFT ANTI JOIN keeps only the trips that have no match.
stop_if_problems(spark.sql("""
    SELECT '01. fact_trips has no rows' AS check_name,
           CASE WHEN COUNT(*) = 0 THEN 1 ELSE 0 END AS problem_count
    FROM workspace.gold.fact_trips

    UNION ALL
    SELECT '02. row count differs from silver',
           ABS((SELECT COUNT(*) FROM workspace.gold.fact_trips)
             - (SELECT COUNT(*) FROM workspace.silver.yellow_trips))

    UNION ALL
    SELECT '03. sum of total_amount differs from silver',
           ABS((SELECT SUM(total_amount) FROM workspace.gold.fact_trips)
             - (SELECT SUM(total_amount) FROM workspace.silver.yellow_trips))

    UNION ALL
    SELECT '04. repeated keys in dim_zone', COUNT(*) - COUNT(DISTINCT location_id)
    FROM workspace.gold.dim_zone

    UNION ALL
    SELECT '05. repeated keys in dim_date', COUNT(*) - COUNT(DISTINCT date_key)
    FROM workspace.gold.dim_date

    UNION ALL
    SELECT '06. repeated keys in dim_payment', COUNT(*) - COUNT(DISTINCT payment_type_id)
    FROM workspace.gold.dim_payment

    UNION ALL
    SELECT '07. trips with no pickup zone', COUNT(*)
    FROM workspace.gold.fact_trips AS trips
    LEFT ANTI JOIN workspace.gold.dim_zone AS zones ON trips.pickup_location_id = zones.location_id

    UNION ALL
    SELECT '08. trips with no dropoff zone', COUNT(*)
    FROM workspace.gold.fact_trips AS trips
    LEFT ANTI JOIN workspace.gold.dim_zone AS zones ON trips.dropoff_location_id = zones.location_id

    UNION ALL
    SELECT '09. trips with no date', COUNT(*)
    FROM workspace.gold.fact_trips AS trips
    LEFT ANTI JOIN workspace.gold.dim_date AS dates ON trips.pickup_date = dates.date_key

    UNION ALL
    SELECT '10. trips with no payment type', COUNT(*)
    FROM workspace.gold.fact_trips AS trips
    LEFT ANTI JOIN workspace.gold.dim_payment AS payments ON trips.payment_type_id = payments.payment_type_id

    ORDER BY check_name
"""))

# NYC Yellow Taxi lakehouse

A bronze, silver and gold pipeline on Databricks Free Edition. It turns NYC Yellow Taxi trip files (January to June 2026) into a star schema and a dashboard.

**Status:** the full pipeline has run on Databricks with the real files, and all quality checks and all 36 tests passed. The dashboard is built.

## Architecture

```mermaid
flowchart LR
    files["TLC trip files (Parquet)<br/>Zone lookup (CSV)"] -->|uploaded by hand| volume["Volume<br/>bronze.landing"]

    subgraph job["Databricks job: taxi_pipeline"]
        direction LR
        bronze["Bronze<br/>raw copy"] -->|clean, remove duplicates, MERGE| silver["Silver<br/>clean trips"]
        silver --> gold["Gold<br/>star schema"]
    end

    volume -->|Auto Loader| bronze
    bronze -->|bad rows and reason| rejected["Silver<br/>rejected trips"]
    gold --> dashboard["Dashboard"]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `yellow_trips_raw`, `taxi_zones_raw` | Copies the files unchanged and adds the file name and load time |
| Silver | `yellow_trips`, `yellow_trips_rejected`, `taxi_zones` | Fixes types and codes, removes duplicates, sets bad rows aside, joins zone names |
| Gold | `fact_trips`, `dim_date`, `dim_zone`, `dim_payment` | Star schema with one fact row per valid trip |

Each layer ends with data quality checks. If a check fails, the job stops and the later layers do not run.

![Job graph with all five tasks succeeded](docs/images/job_run.png)

This run took 3 minutes 13 seconds on serverless compute.

## Business questions

1. How do trips and revenue change from day to day?
2. Which pickup zones earn the most?
3. When is demand highest during the week?
4. How do passengers pay, and how well do card users tip?
5. What are the most popular drop-off zones for each pickup borough?

The queries are in [08_business_queries.sql](notebooks/08_business_queries.sql).

## What the raw data looked like

Bronze holds **22,836,530 trips** from six monthly files, and every file matches its source row for row. Profiling shaped the cleaning rules:

| Finding | Decision |
|---|---|
| All 5,825,780 Flex Fare trips have the same five empty columns, and no other trips do | Keep them, because this is how they are reported |
| 118,356 of the 132,643 rows with a negative total cancel out a matching trip | Treat them as refunds and reject both rows, so revenue is not overstated |
| 286,176 trips have the same pickup and drop-off time | Keep them, but treat the duration as unknown |
| The longest trip is recorded as 328,522.2 miles | Keep extreme values, but mark them with a warning |

The full results are in [profiling_results.md](docs/profiling_results.md).

## Results

Of the 22,836,530 trips in bronze, 22,585,427 reached gold. The other 251,103 (about 1.1%) are in the rejected table with a reason.

| Question | Answer |
|---|---|
| Busiest day | 14 May 2026, with 162,450 trips and $5.25 million in revenue |
| Quietest day | 23 February 2026, with 25,826 trips |
| Top pickup zone by revenue | JFK Airport, with 9.83% of revenue. LaGuardia Airport is second with 5.72%. |
| Top pickup zone by trips, among the 10 highest earners | Upper East Side South, with 1,028,866 trips |
| Busiest hour | Thursday 6 to 7 p.m., with 10,222 trips on average |
| Payment | 65.1% credit card, 25.79% Flex Fare, 8.73% cash |
| Card tips | 21.39% of the fare |

"Revenue" is the total charged to passengers, including taxes, tolls and card tips.

**Reruns are safe.** After running the whole job a second time, silver still had 22,585,427 trips and the rejected table still had 251,103.

## Dashboard

**Average trips by weekday and hour** (day 1 is Sunday, day 7 is Saturday)

![Heatmap of average trips by weekday and hour](docs/images/demand_heatmap.png)

<!-- Waiting for two corrected screenshots. Move these lines out of this comment when they are saved:
**Daily revenue and its 7-day average**

![Line chart of daily revenue](docs/images/daily_trend.png)

**Top 10 pickup zones by revenue**

![Bar chart of the top pickup zones](docs/images/top_zones.png)
-->

## Setup

You need a Databricks workspace with a catalog named `workspace`. If yours has another name, change it in the notebooks.

1. **Get the code.** In Databricks, create a Git folder from this repository.
2. **Create the schemas and volumes.** Run `notebooks/00_setup`.
3. **Get the data.** Download the Yellow Taxi files for January to June 2026 and the Taxi Zone Lookup Table from the [TLC website](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
4. **Upload the data** to the `workspace.bronze.landing` volume:
   - trip files into a folder named `yellow_tripdata`
   - `taxi_zone_lookup.csv` into a folder named `taxi_zone_lookup`
5. **Run the tests.** Run `notebooks/run_tests`.
6. **Deploy the job.** Open the Git folder, open the **Deployments** panel, choose the `dev` target and click **Deploy**.
7. **Run the job.** In the same panel, click the run icon next to `taxi_pipeline`.
8. **Build the dashboard** from the five queries in `notebooks/08_business_queries`.

## Project structure

```
databricks.yml                  project definition
resources/taxi_pipeline.job.yml the job and its task order
notebooks/
  00_setup.sql                  schemas and volumes
  01_bronze_load.py             files to bronze, with checks
  02_bronze_check.sql           shows that a rerun adds no duplicates
  03_bronze_profile.sql         measures data problems in bronze
  04_silver.py                  bronze to silver, with checks
  05_gold_dimensions.sql        dimension tables
  06_gold_fact.sql              fact table
  07_checks.py                  star schema checks
  08_business_queries.sql       queries for the dashboard
  transformations.py            silver cleaning functions
  quality.py                    stops the job when a check fails
  run_tests.py                  runs pytest in Databricks
tests/test_transformations.py   tests on made-up data
docs/design.md                  full design
docs/profiling_results.md       what profiling found
```

## Design decisions

| Decision | Reason |
|---|---|
| Auto Loader for the trip files | It remembers which files are loaded, so a rerun skips them. It also handles a new column, such as `request_source`, which first appears in the June file. |
| Bad rows go to a separate table | Every rejected row keeps its reason, so nothing disappears without explanation. |
| `trip_id` is a hash of all source columns | TLC provides no trip ID. The hash finds exact duplicates and gives `MERGE` a key. |
| `MERGE` that only inserts | A rerun adds only trips that are not in silver yet. |
| Gold is fully rebuilt | It is simple, and gold always matches silver. |
| `dim_zone` is joined twice | A trip has a pickup zone and a drop-off zone. |
| TLC codes are the dimension keys | They are short and stable enough for this project, so no extra keys are needed. |
| Cleaning code is in plain functions | pytest can test it without the real data. |

## Limitations

- **Refunds are inferred.** The data has no refund flag, so two rows for the same trip that add up to 0 are treated as a refund. Negative rows with no match are rejected on their own.
- **Rows with a warning are kept**, so averages of distance and duration should leave them out.
- **Vendors report surcharges differently.** Use `total_amount` for revenue, and do not compare the separate charges between vendors.
- **Exact duplicates would be removed as errors.** Bronze has none today. Without a trip ID, two real trips with identical values cannot be told apart.
- **Changing a cleaning rule needs a rebuild.** Drop both silver trip tables and run the job again.
- **Silver reads all of bronze on every run.** This is simple but would not suit much larger data.
- **The period is fixed** to January to June 2026 in `transformations.py` and `05_gold_dimensions.sql`.
- **Cash tips are not in the data**, so tip analysis covers card payments only.
- **Files are uploaded by hand**, because Free Edition restricts internet access. The job has no schedule.
- **Free Edition** offers serverless compute only, with a usage quota.

## Data source

[NYC Taxi and Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Technology providers supply the data, and TLC does not guarantee its accuracy.

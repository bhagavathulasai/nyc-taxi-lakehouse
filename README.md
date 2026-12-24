# NYC Yellow Taxi lakehouse

A bronze, silver and gold pipeline on Databricks Free Edition. It turns NYC Yellow Taxi trip files (January to June 2026) into a star schema and a dashboard.

**Status:** the code is written and tested on made-up data. It has not yet been run on Databricks with the real files, so this README has no results.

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

## Business questions

1. How do trips and revenue change from day to day?
2. Which pickup zones earn the most?
3. When is demand highest during the week?
4. How do passengers pay, and how well do card users tip?
5. What are the most popular drop-off zones for each pickup borough?

The queries are in [08_business_queries.sql](notebooks/08_business_queries.sql).

## Dashboard

Screenshots will be added after the first full run.

<!-- After the run, save the screenshots in docs/images/ and move these lines out of this comment:
![Daily trips and revenue](docs/images/daily_trend.png)
![Top pickup zones](docs/images/top_zones.png)
![Demand by weekday and hour](docs/images/demand_heatmap.png)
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

- **The cleaning rules are provisional.** They cover impossible values only. Limits for extreme fares, distances and durations will be set after profiling the real data.
- **Negative fares are rejected.** Some may be refunds. If so, the original fare still counts and revenue is overstated.
- **Exact duplicates are assumed to be errors.** Without a trip ID, two real trips with identical values cannot be told apart.
- **Changing a cleaning rule needs a rebuild.** Drop both silver trip tables and run the job again.
- **Silver reads all of bronze on every run.** This is simple but would not suit much larger data.
- **The period is fixed** to January to June 2026 in `transformations.py` and `05_gold_dimensions.sql`.
- **Cash tips are not in the data**, so tip analysis covers card payments only.
- **"Revenue" means the total charged to passengers**, including taxes, tolls and card tips.
- **Files are uploaded by hand**, because Free Edition restricts internet access. The job has no schedule.
- **Free Edition** offers serverless compute only, with a usage quota.

## Data source

[NYC Taxi and Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Technology providers supply the data, and TLC does not guarantee its accuracy.

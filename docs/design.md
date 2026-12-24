# Design: NYC Yellow Taxi medallion pipeline

Status on 2026-12-24: all layers, the job and the tests are written but have not been run on Databricks. The silver rules are provisional until the real data is profiled.

What this design is based on:

- **Column names and types** were read from the six local Parquet files (January to June 2026).
- **Zone facts** come from the local `taxi_zone_lookup.csv`.
- **Code meanings** come from the TLC data dictionary dated 5 November 2026.
- **Trip data has not been profiled.** This document has no trip row counts. Data quality problems are things to look for, not findings.

## 1. Overview

```
Local files -> Volume (manual upload) -> Bronze -> Silver -> Gold
                                         raw       clean     star schema
```

| Layer | Purpose | How it loads |
|---|---|---|
| Bronze | Exact copy of the source, plus where each row came from | Auto Loader, which skips files it has already loaded |
| Silver | Clean names, correct types, duplicates removed, bad rows set aside | `MERGE` that inserts only new trips |
| Gold | Star schema for analysis | Full rebuild |

Gold is fully rebuilt because the source is small and a rebuild is easy to explain and safe to re-run. Silver uses `MERGE` on `trip_id`, so a rerun adds nothing. `MERGE` does not revisit old rows: after changing a cleaning rule, drop both silver trip tables and run silver again.

### Questions gold should answer

1. How do trips and revenue change by day, weekday and hour?
2. Which pickup and drop-off zones are busiest and earn the most?
3. How do passengers pay, and how well do card users tip?
4. Which drop-off zones are most popular from each borough?

## 2. Databricks Free Edition check

| Feature | What the docs say | Effect on this design |
|---|---|---|
| Compute | Serverless only, with a usage quota | No cluster settings |
| SQL warehouse | One, size 2X-Small | Enough to try first; no performance claim made |
| Jobs | At most 5 concurrent job tasks | Notebooks run one after another |
| Internet | Limited to a set of trusted domains | Files are uploaded by hand |
| Volume upload | 5 GB per file in the UI | Every file here is under 70 MB |
| RDDs, `CACHE TABLE`, global temp views | Not supported on serverless | Not used |
| `NOT NULL` and `CHECK` | Enforced | Can be used on silver and gold |
| Primary and foreign keys | Informational only, not enforced | Keys must be tested with queries |

**Not confirmed:** the Free Edition pages do not say whether Git folders, volumes or Auto Loader are included. Running the setup and bronze notebooks will confirm each one.

Auto Loader loads the files. It runs with the `availableNow` trigger, which loads everything that is waiting and then stops. Databricks recommends this trigger on serverless, where time-based triggers are not supported.

## 3. Folder structure

```
Taxi Data Pipeline/
├── CLAUDE.md
├── README.md
├── .gitignore                  excludes Trip Record Data/
├── databricks.yml              project definition
├── resources/
│   └── taxi_pipeline.job.yml   the job and its task order
├── docs/
│   ├── design.md               this file
│   └── profiling_results.md    real query output, pasted in after each run
├── notebooks/
│   ├── 00_setup.sql            schemas and volumes
│   ├── 01_bronze_load.py       files -> bronze, with checks
│   ├── 02_bronze_check.sql     proves the load is safe to re-run
│   ├── 03_bronze_profile.sql   measures the problems in section 7
│   ├── 04_silver.py            bronze -> silver, with checks
│   ├── 05_gold_dimensions.sql  dimension tables
│   ├── 06_gold_fact.sql        fact table
│   ├── 07_checks.py            star schema checks
│   ├── 08_business_queries.sql five queries for the dashboard
│   ├── transformations.py      silver cleaning functions
│   ├── quality.py              stops the job when a check fails
│   └── run_tests.py            runs pytest in Databricks
├── tests/
│   └── test_transformations.py tests on made-up data
└── Trip Record Data/           local only, never committed
```

The number in each file name is the run order.

## 4. Names

The catalog is assumed to be `workspace`. **Check the real name in Catalog Explorer before setup.**

| Object | Name |
|---|---|
| Volume for source files | `workspace.bronze.landing` |
| Volume for Auto Loader state | `workspace.bronze.checkpoints` |
| Trip files | `/Volumes/workspace/bronze/landing/yellow_tripdata/` |
| Zone file | `/Volumes/workspace/bronze/landing/taxi_zone_lookup/` |
| Bronze tables | `bronze.yellow_trips_raw`, `bronze.taxi_zones_raw` |
| Silver tables | `silver.yellow_trips`, `silver.yellow_trips_rejected`, `silver.taxi_zones` |
| Gold fact | `gold.fact_trips` |
| Gold dimensions | `gold.dim_date`, `gold.dim_zone`, `gold.dim_payment` |

All table and column names from silver onwards use `snake_case`.

## 5. Bronze and silver columns

### 5.1 `bronze.yellow_trips_raw`

One row per row in the source files. Names and values are not changed.

| Column | Type in the files |
|---|---|
| `VendorID`, `PULocationID`, `DOLocationID` | INT |
| `tpep_pickup_datetime`, `tpep_dropoff_datetime` | Timestamp with no time zone |
| `passenger_count`, `RatecodeID`, `payment_type` | BIGINT |
| `store_and_fwd_flag` | STRING |
| `trip_distance` | DOUBLE |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `Airport_fee`, `cbd_congestion_fee` | DOUBLE |
| `request_source` | STRING, **June file only** |
| `_rescued_data` | STRING, added by Auto Loader for values that do not fit the schema |
| `_source_file` | STRING, added by us from `_metadata.file_name` |
| `_ingested_at` | TIMESTAMP, added by us |

**Schema change:** January to May have the same 20 columns. June has those 20 plus `request_source`, which is NULL in bronze for January to May. When Auto Loader first meets a new column, it saves the column and stops with `UnknownFieldException`. Running the notebook again loads the file.

### 5.2 `bronze.taxi_zones_raw`

`LocationID`, `Borough`, `Zone` and `service_zone`, all kept as STRING, plus `_source_file` and `_ingested_at`.

### 5.3 `silver.yellow_trips`

One row per valid, distinct trip record.

| Column | Type | Source or rule |
|---|---|---|
| `trip_id` | STRING | SHA-256 hash of every source column. TLC gives no trip ID, so this finds exact duplicates and is the `MERGE` key |
| `vendor_id` | INT | `VendorID`; missing or unlisted becomes -1 |
| `pickup_datetime` | Same as bronze | `tpep_pickup_datetime` |
| `dropoff_datetime` | Same as bronze | `tpep_dropoff_datetime` |
| `pickup_date` | DATE | From `pickup_datetime` |
| `pickup_hour` | INT | From `pickup_datetime`, 0 to 23 |
| `trip_duration_minutes` | DECIMAL(10,2) | Drop-off minus pickup |
| `passenger_count` | INT | 0 becomes NULL |
| `trip_distance_miles` | DOUBLE | `trip_distance` |
| `rate_code_id` | INT | `RatecodeID`; missing or unlisted becomes 99 (unknown) |
| `store_and_fwd_flag` | STRING | Unchanged |
| `pickup_location_id` | INT | `PULocationID`; missing or not in the lookup becomes 264 (unknown) |
| `dropoff_location_id` | INT | `DOLocationID`; same rule |
| `pickup_borough`, `pickup_zone`, `dropoff_borough`, `dropoff_zone` | STRING | Joined from `silver.taxi_zones` |
| `payment_type_id` | INT | `payment_type`; missing or unlisted becomes 5 (unknown) |
| `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `total_amount`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee` | DECIMAL(10,2) | Converted from DOUBLE, because money should be exact |
| `request_source` | STRING | Unchanged |
| `quality_warning` | STRING | First warning that applies, otherwise NULL |
| `source_file` | STRING | `_source_file` |

### 5.4 `silver.yellow_trips_rejected`

Rows that fail a "Reject" rule in section 7. It has the original bronze columns plus `trip_id` and `reject_reason` (the first rule that failed). Nothing is silently deleted, so every rejection can be explained.

### 5.5 `silver.taxi_zones`

| Column | Type | Rule |
|---|---|---|
| `location_id` | INT | Converted from STRING |
| `borough` | STRING | `N/A` becomes `Outside of NYC` for ID 265 |
| `zone_name` | STRING | `N/A` becomes `Unknown` for ID 264 |
| `service_zone` | STRING | `N/A` becomes `Unknown` |

## 6. Gold star schema

**Grain:** one row in `fact_trips` is one valid yellow taxi trip record.

```mermaid
erDiagram
    dim_date ||--o{ fact_trips : "pickup date"
    dim_zone ||--o{ fact_trips : "pickup zone"
    dim_zone ||--o{ fact_trips : "dropoff zone"
    dim_payment ||--o{ fact_trips : "payment type"
```

### 6.1 `gold.fact_trips`

| Group | Columns |
|---|---|
| Keys to dimensions | `pickup_date`, `pickup_location_id`, `dropoff_location_id`, `payment_type_id` |
| Trip details | `pickup_datetime`, `dropoff_datetime`, `pickup_hour`, `quality_warning` |
| Trip measures | `passenger_count`, `trip_distance_miles`, `trip_duration_minutes` |
| Money measures | `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`, `total_amount` |

### 6.2 Dimensions

| Table | Key | Other columns | Built from |
|---|---|---|---|
| `dim_date` | `date_key` (DATE) | `year`, `month`, `month_name`, `day_of_month`, `day_of_week`, `day_name`, `is_weekend` | Generated, 2026-01-01 to 2026-06-30 |
| `dim_zone` | `location_id` | `borough`, `zone_name`, `service_zone` | `silver.taxi_zones` |
| `dim_payment` | `payment_type_id` | `payment_type_name` | TLC dictionary |

Code values from the TLC dictionary:

- **Vendor:** 1 Creative Mobile Technologies, 2 Curb Mobility, 6 Myle Technologies, 7 Helix
- **Rate code:** 1 Standard, 2 JFK, 3 Newark, 4 Nassau or Westchester, 5 Negotiated fare, 6 Group ride, 99 Unknown
- **Payment type:** 0 Flex Fare, 1 Credit card, 2 Cash, 3 No charge, 4 Dispute, 5 Unknown, 6 Voided trip

### 6.3 Design choices to be able to explain

- **`dim_zone` is used twice**, once for pickup and once for drop-off. This is called a role-playing dimension. A query joins to it twice with different aliases.
- **TLC codes are used as keys**, with no generated surrogate keys. The codes are short, and this project does not track changes to dimensions over time.
- **`pickup_hour` stays in the fact table.** An hour dimension would add a join and little information.
- **Vendor and rate code stop at silver.** None of the five business questions uses them. Each would need its own small dimension if that changes.
- **`request_source` stops at silver.** Only the June file has it, so a six-month comparison would mislead.
- **There are no summary tables yet.** Add one only if a real query needs it.

## 7. Data quality problems to look for

What each action means:

- **Reject:** move the row to `yellow_trips_rejected`.
- **Warn:** keep the row and fill `quality_warning`.
- **Fix:** replace the value using the rule in section 5.3.

These actions are proposals. Confirm them after `03_bronze_profile.sql` shows how common each problem is.

**In the code now:** the Reject rules 1, 2, 3, 6 and 9, the Fix rules, and the warnings that need no limit (zero distance, zero fare, total does not add up, pickup not in the file's month). Rules 5, 8 and the "extremely high" parts of 10 and 14 are not coded, because their limits must come from the real data.

### Trip data

| # | Problem | How to check | Proposed action |
|---|---|---|---|
| 1 | Missing pickup or drop-off time | Either is NULL | Reject |
| 2 | Drop-off at or before pickup | Compare the two times | Reject |
| 3 | Pickup outside the project period | Before 2026-01-01, or on or after 2026-07-01 | Reject |
| 4 | Pickup month differs from the file's month | Compare with the file name | Warn |
| 5 | Very long trips | Look at the spread of durations | Warn; set the limit after profiling |
| 6 | Negative distance | `trip_distance < 0` | Reject |
| 7 | Zero distance | `trip_distance = 0` | Warn |
| 8 | Impossibly long distance or high speed | Look at the largest values, and miles per hour | Warn; set the limit after profiling |
| 9 | Negative fare or total | Amount below 0; look for a matching positive row | Reject; see open decision 1 |
| 10 | Zero or extremely high fare | Look at both ends of the range | Warn; set the limit after profiling |
| 11 | `total_amount` does not equal its parts | Compare with the sum of the other nine money columns, within 0.01 | Warn |
| 12 | Exact duplicate rows | Group by all source columns | Keep one copy |
| 13 | Missing passenger count, rate code or surcharges | Count NULLs by `payment_type` and vendor | Keep; missing rate code becomes 99 |
| 14 | Passenger count of 0 or unusually high | Count each value | 0 becomes NULL; Warn if high |
| 15 | Codes not in the TLC dictionary | Compare vendor, rate and payment codes with section 6.2 | Fix to unknown |
| 16 | Zone IDs not in the lookup | Join to zones and find rows with no match | Fix to 264 |
| 17 | Trips with unknown zones | Count IDs 264 and 265 | Keep |

### Files and lookup

| # | Problem | What is known | Action |
|---|---|---|---|
| 18 | Columns change between files | Confirmed: `request_source` is only in June | Allow new columns in bronze |
| 19 | The same file loaded twice | Auto Loader identifies files by path, so the same file under a new name would load again | Never rename or replace an uploaded file; run `02_bronze_check.sql` |
| 20 | Zone names are not unique | Confirmed: Corona is IDs 56 and 57; Governor's Island/Ellis Island/Liberty Island is 103, 104 and 105 | Join and group by `location_id`, not by name |
| 21 | `N/A` stored as text | Confirmed: IDs 264 and 265 | Replace in silver |

### Limits of the source that cleaning cannot fix

- **Cash tips are not recorded.** Tip analysis should use credit card trips only.
- **TLC does not guarantee accuracy.** Technology providers supply the data.
- **There is no trip ID.** Two real trips with identical values would look like a duplicate.
- **Timestamps carry no time zone.** They are assumed to be New York local time. Clocks went forward on 8 March 2026, so a trip that crossed 2 a.m. that day looks one hour too long.

## 8. Final checks

Checks 1 to 5 are in the notebooks and fail the job. Check 6 is done by hand: run the job twice and compare the counts.

1. Bronze rows = silver rows + rejected rows + duplicate rows removed.
2. `fact_trips` has the same number of rows as `silver.yellow_trips`.
3. The sum of `total_amount` is the same in silver and gold.
4. Every dimension key is unique and not NULL.
5. Every key in `fact_trips` finds a match in its dimension.
6. Running the whole pipeline again gives the same counts.

## 9. Phases

Each phase ends with a stop: run the code, paste the output, and review it.

1. **Setup:** Git, Databricks Git folder, schemas, volume and file upload
2. **Bronze:** load, then profile
3. **Silver:** agree the rules in section 7, then clean
4. **Gold:** dimensions, fact table and final checks
5. **Finish:** a simple job to run the notebooks in order, and the README

## 10. Open decisions

1. **Negative amounts.** They may be refunds or corrections of another row. Rejecting them while keeping the original row would overstate revenue. Decide after checking for matching positive rows.
2. **Limits for warnings** on duration, distance, speed, fare and passenger count. Decide after profiling.
3. **Catalog name.** Confirm that it is `workspace`.

## Sources

- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations)
- [Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/)
- [Upload files to a volume](https://docs.databricks.com/aws/en/ingestion/file-upload/upload-to-volume)
- [Git folders](https://docs.databricks.com/aws/en/repos/)
- [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [Auto Loader schema evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema)
- [Auto Loader FAQ](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq)
- [Streaming checkpoints](https://docs.databricks.com/aws/en/structured-streaming/checkpoints)
- [File metadata column](https://docs.databricks.com/aws/en/ingestion/file-metadata-column)
- [Table constraints](https://docs.databricks.com/aws/en/tables/constraints)
- [TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [TLC yellow taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

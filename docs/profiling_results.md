# Pipeline results, 24 December 2026

Results of `01_bronze_load`, `02_bronze_check` and `03_bronze_profile` on Databricks, after loading all six files.

## Load checks

All four checks in `01_bronze_load` returned 0 problems.

| File | Rows in file | Rows in bronze | Times loaded | Rows with `request_source` | Pickups outside the file's month |
|---|---|---|---|---|---|
| 2026-01 | 3,724,889 | 3,724,889 | 1 | 0 | 7 |
| 2026-02 | 3,399,866 | 3,399,866 | 1 | 0 | 16 |
| 2026-03 | 3,952,451 | 3,952,451 | 1 | 0 | 19 |
| 2026-04 | 3,831,240 | 3,831,240 | 1 | 0 | 12 |
| 2026-05 | 4,090,836 | 4,090,836 | 1 | 0 | 14 |
| 2026-06 | 3,837,248 | 3,837,248 | 1 | 1,013,180 | 17 |
| **Total** | **22,836,530** | **22,836,530** | | | |

No values were rescued. The table history shows June loading on its own, after January to May.

## What we found and what silver does

| Check | Finding | Silver rule |
|---|---|---|
| 2, 3 Nulls | Five columns are NULL on 5,825,780 rows. These are all the Flex Fare rows (payment type 0) and no others. | Keep. This is how Flex Fare trips are reported. |
| 4a Exact duplicates | 0 | Still remove them, in case a later file has some |
| 4b Same vendor, times and zones | 134,504 groups of 2 rows and 12 groups of 3 | These columns do not identify one row, so `trip_id` hashes every source column |
| 5a, 5b Negative totals | 132,643 rows, and 118,356 of them have a matching positive row | Reject both rows of a pair. Also reject negatives with no match. |
| 6 Pickup outside January to June 2026 | 15 | Reject |
| 6 Drop-off before pickup | 6 | Reject |
| 6 Drop-off equals pickup | 286,176 | Keep, with an unknown duration. See check 12 below. |
| 6 Over 3 hours | 8,252, of which 184 are over 24 hours | Keep with a warning |
| 7 Zero distance | 704,850, of which 525,191 have different pickup and drop-off zones | Keep with a warning. The distance is missing, but the trip looks real. |
| 7 Over 100 miles | 916. The longest is 328,522.2 miles. | Keep with a warning |
| 9 Passenger count | 75,279 rows with 0, and 24 rows with 7 or more | 0 becomes NULL. 7 or more gets a warning. |
| 9 Codes | Every code is in the TLC dictionary | No change needed |
| 10 Zones | Every zone ID is in the lookup | No change needed |
| 11 Total equals its parts | True for 14,665,977 rows | No warning. See check 13 below. |

## Spread of values (check 8)

| Column | Smallest | 1% | Middle | 99% | 99.9% | Largest |
|---|---|---|---|---|---|---|
| `fare_amount` | -2,555.20 | 3.00 | 15.60 | 81.40 | 144.40 | 7,045.00 |
| `total_amount` | -2,560.20 | 7.90 | 23.60 | 105.60 | 178.20 | 7,053.50 |
| `trip_distance` | 0 | 0 | 1.83 | 19.46 | 29.78 | 328,522.20 |
| minutes | -186.67 | 0 | 13.87 | 73.80 | 122.68 | 9,983.93 |

The warning limits (180 minutes, 100 miles, a fare of 500) are well above the 99.9% values, so they mark only extreme trips.

## Checks 12 and 13

**Check 12: the missing drop-off time belongs to vendor 7.** All 284,280 vendor 7 rows have the same pickup and drop-off time, and 279,272 of them have a distance above 0. They are real trips without a usable drop-off time, so rejecting them would have removed a whole vendor.

**Check 13: the vendors report surcharges differently.**

- For vendor 1, `extra` already includes the surcharges. Adding the surcharge columns again counts them twice.
- Flex Fare rows have no congestion surcharge or airport fee value, although the total can include them.
- For vendor 2, apart from Flex Fare, the parts add up on 13,135,482 of 13,152,377 rows.

So `total_amount` is used for revenue, and the separate charges should not be compared between vendors.

## Full job run

All five tasks succeeded in 3 minutes 13 seconds, so every check in bronze, silver and gold returned 0 problems.

| Stage | Trips |
|---|---|
| Bronze | 22,836,530 |
| Gold | 22,585,427 |
| Rejected in silver | 251,103 |

The rejected number is bronze minus gold. It can be calculated this way because bronze has no exact duplicates.

**Rerun:** the whole job was run a second time and succeeded in 3 minutes 19 seconds. A row count before and after gave the same result, so the rerun added nothing.

| Table | Before the rerun | After the rerun |
|---|---|---|
| `silver.yellow_trips` | 22,585,427 | 22,585,427 |
| `silver.yellow_trips_rejected` | 251,103 | 251,103 |

## Business query results

**Payment types (question 4)**

| Payment type | Trips | Share | Average total | Tip as a share of the fare |
|---|---|---|---|---|
| Credit card | 14,702,809 | 65.10% | 30.16 | 21.39% |
| Flex Fare | 5,825,642 | 25.79% | 32.87 | not shown |
| Cash | 1,971,027 | 8.73% | 25.59 | not recorded |
| No charge | 49,514 | 0.22% | 19.72 | not shown |
| Dispute | 36,433 | 0.16% | 23.06 | not shown |
| Unknown | 2 | 0.00% | 0.00 | not shown |

**Top 10 pickup zones by revenue (question 2)**

| Zone | Borough | Trips | Revenue | Share of revenue |
|---|---|---|---|---|
| JFK Airport (132) | Queens | 839,336 | 67,528,323.92 | 9.83% |
| LaGuardia Airport (138) | Queens | 553,001 | 39,316,978.19 | 5.72% |
| Midtown Center (161) | Manhattan | 922,949 | 25,604,320.81 | 3.73% |
| Upper East Side South (237) | Manhattan | 1,028,866 | 22,831,212.14 | 3.32% |
| Upper East Side North (236) | Manhattan | 937,820 | 21,411,551.29 | 3.12% |
| Times Sq/Theatre District (230) | Manhattan | 637,096 | 19,600,712.22 | 2.85% |
| Midtown East (162) | Manhattan | 680,738 | 18,023,044.54 | 2.62% |
| Penn Station/Madison Sq West (186) | Manhattan | 660,857 | 17,861,283.44 | 2.60% |
| East Chelsea (68) | Manhattan | 562,088 | 16,045,847.25 | 2.34% |
| Lincoln Square East (142) | Manhattan | 658,776 | 15,792,165.53 | 2.30% |

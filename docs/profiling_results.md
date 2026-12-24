# Bronze results, 24 December 2026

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

**These figures come from a local run on the same six files. Run checks 12 and 13 in Databricks to confirm them.**

**Check 12: the missing drop-off time belongs to vendor 7.** All 284,280 vendor 7 rows have the same pickup and drop-off time, and 279,272 of them have a distance above 0. They are real trips without a usable drop-off time, so rejecting them would have removed a whole vendor.

**Check 13: the vendors report surcharges differently.**

- For vendor 1, `extra` already includes the surcharges. Adding the surcharge columns again counts them twice.
- Flex Fare rows have no congestion surcharge or airport fee value, although the total can include them.
- For vendor 2, apart from Flex Fare, the parts add up on 13,135,482 of 13,152,377 rows.

So `total_amount` is used for revenue, and the separate charges should not be compared between vendors.

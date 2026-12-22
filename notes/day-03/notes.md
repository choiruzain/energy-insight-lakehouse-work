# Day 3 notes: Silver and Gold with data quality rules

**Proof:** [Pipeline graph](graph.png). The commit link is added to the Day 3 Issue after the merge.

## What I built
A Lakeflow pipeline, `nem_quality`, from the Day 2 Bronze table to Silver and Gold, with six quality rules. A MERGE keeps a `price_spikes` table with no duplicates.

- Practice run, 7 rows: 2 kept in Silver, 5 rejected, each with a different reason. Every rule failed once.
- Real run: 525,600 rows checked and kept in Silver, 0 rejected, 1,825 Gold rows (5 regions × 365 days, 288 intervals each).
- MERGE: the first run added 154 half-hours above $5,000. The second run changed nothing. Victoria from April to June 2025 gave 15, the same as the AER count on Day 1.

## What I learned
- A rule can warn, drop or fail. Warn keeps the row and counts it. Drop removes it from Silver.
- A dropped row is only counted, so I save it in the rejected table first, with its reason.
- Practice rows with mistakes prove the rules work, because the real AEMO data has no bad rows.
- MERGE only adds what is new, so running it twice is safe.

## What went wrong and how I fixed it
The first pipeline run failed with `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT`, because the tables use the `TIMESTAMP_NTZ` time type. I added the table property `delta.feature.timestampNtz` to the three tables that hold it, and the pipeline ran.

## Screenshots
The real run, from Bronze to Gold, with all rules met.

![Pipeline graph: 526K rows checked and kept in Silver, 0 rejected, 1.8K Gold rows](graph.png)

The practice run: each rule caught one row.

![All seven practice rows written, and six rules each failing once](practice-rules.png)

The counts for the full year.

![525600 rows checked and in Silver, 0 rejected, 1825 Gold rows](counts.png)

The second MERGE changed nothing.

![The second MERGE shows zero rows affected, updated, deleted and inserted](second-merge.png)

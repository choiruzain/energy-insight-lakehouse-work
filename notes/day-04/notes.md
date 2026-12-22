# Day 4 notes: Gold model, dashboard and scheduled job

**Proof:** the commit link is added to the Day 4 Issue after the merge.

## What I built
- A third Gold table, `gold_monthly_nem`: 60 rows, one per region and month.
- A speed test: 200 small files took 1.46 s. After liquid clustering and `OPTIMIZE`, 1 file took 0.80 s, with the same answer ($17,500).
- A dashboard with three charts: monthly prices by region, half-hours above $5,000 by region, and Victoria on 12 June 2025.
- A Job, `nem_daily`: it refreshes the pipeline, then checks for missing days. It's scheduled daily but paused, and emails me if it fails. A manual run passed in 1 m 17 s.
- The missing-day check found 0 missing and 0 incomplete days.

## What I learned
*(Write 3 to 5 sentences in your own words.)*

## Screenshots
![Before: 200 mixed small files. After: 1 file grouped by region and day](clustering.png)

![Before: 200 files, 1.46 s. After: 1 file, 0.8 s. 0 missing days](optimise.png)

![Monthly average price and spike half-hours by region](dashboard.png)

![Victoria's price on 12 June 2025 reaches $17,500 in the evening](vic-12-june.png)

![The nem_daily Job: one successful run, schedule paused](job.png)

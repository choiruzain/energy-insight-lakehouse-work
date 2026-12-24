# Energy Insight Lakehouse

[![Tests and deploy](https://github.com/choiruzain/energy-insight-lakehouse-work/actions/workflows/tests.yml/badge.svg)](https://github.com/choiruzain/energy-insight-lakehouse-work/actions/workflows/tests.yml)

Explains electricity price spikes in Victoria, Australia, using public market data and the regulator's reports.

This is my own build of the [Energy Insight Lakehouse course](https://github.com/choiruzain/energy-insight-lakehouse-course), which I designed and tested. The course has step-by-step walkthroughs for Days 0 to 7; this repository has the result: code, pipeline, tests, notes and screenshots. A small personal project, in progress.

**Project page:** [the whole story, Days 0 to 14](https://choiruzain.github.io/energy-insight-lakehouse-work/), with findings, one short story per day, costs and limits.

**Status:** all 14 days done (24 December 2026). This repository holds the code for Days 0 to 7: quality rules, Gold tables, a dashboard, a scheduled Job, governance, and automatic deployment from GitHub. The code for Days 8 to 13 (the document assistant, Terraform and the forecast) is in the course repository's solutions, and the project page links each day.

## Evidence at a glance

| What it shows | The evidence |
|---|---|
| Automated testing and deployment | Every push to `main` runs the tests, then deploys the pipeline and Job to Databricks as an Asset Bundle: [run history](https://github.com/choiruzain/energy-insight-lakehouse-work/actions/workflows/tests.yml?query=branch%3Amain), [workflow](.github/workflows/tests.yml), [bundle](databricks.yml) |
| Tests | 14 tests on the cleaning rules (broken dates, missing values, duplicates, negative prices, midnight) and the Bronze schema: [tests/](tests) |
| Incremental loading with Structured Streaming | Auto Loader loaded 60 files and 525,600 rows; a second run added 0 files and 0 rows: [Day 2 notes](notes/day-02/notes.md), [code](notebooks/day02_autoloader.py) |
| Data quality, no rows lost | 6 quality rules; 525,600 rows checked, 0 rejected; every rejected row keeps its reason: [Day 3 notes](notes/day-03/notes.md), [pipeline](notebooks/nem_quality.py) |
| Safe re-runs | MERGE into `price_spikes`: the first run added 154 rows, the second changed nothing: [Day 3 notes](notes/day-03/notes.md) |
| Accuracy against a published source | Victoria, April to June 2025: 15 half-hours above $5,000, the same as the regulator's report: [Day 1 notes](notes/day-01/notes.md) |
| Monitoring | The Job checks each region in Gold for missing or incomplete days and emails on failure; its daily schedule is paused, so it runs when started: [check](notebooks/day04_check.py), [Job](resources/nem_daily.job.yml) |
| Governance | Comments and tags, a reader group limited to Gold, lineage from file to dashboard: [Day 5 notes](notes/day-05/notes.md) |
| Analysis | Spikes are 0.12% of the time but 20% of the spot cost: [the analysis](analysis/vic-price-spike.md), [queries](analysis/queries.sql) |
| How the work was done | One Issue per day (Days 1 to 7); from Day 2, every change went through a pull request merged after the tests passed: [pull requests](https://github.com/choiruzain/energy-insight-lakehouse-work/pulls?q=is%3Apr+is%3Amerged), [Issues](https://github.com/choiruzain/energy-insight-lakehouse-work/issues?q=is%3Aissue) |

![Price and demand in Victoria on 12 June 2025](docs/images/spike-2025-06-12.png)

On 12 June 2025 the price reached $17,500 per MWh. Demand peaked higher the next day, but the price stayed at or below $1,006, so demand alone doesn't explain the spike. The regulator's report (see Sources) points to high demand, low wind and power station outages together.

## What is built

![What is built after Day 6: AEMO files flow through Bronze, the nem_quality pipeline, Silver and Gold to a dashboard. A Job runs it; GitHub Actions deploys it. Planned parts are dashed](docs/images/architecture-built.png)

| Day | Built | Proof | Walkthrough |
|---|---|---|---|
| 0 | Optional: Apache Spark 4.3.0 on my own Always Free Oracle Cloud server (Ubuntu, SSH, swap, a US$0.01 budget alert); `make run` runs the local pipeline on a laptop | [notes](notes/day-00/notes.md) | [Day 0](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-00.md) |
| 1 | Bronze, Silver and Gold tables for Victoria, April to June 2025 | [notes](notes/day-01/notes.md) | [Day 1](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-01.md) |
| 2 | Auto Loader as a Spark Structured Streaming query: a full year for 5 regions, loading only new files, with a checkpoint so a second run adds 0 rows | [notes](notes/day-02/notes.md) | [Day 2](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-02.md) |
| 3 | Lakeflow pipeline `nem_quality` with 6 quality rules; 525,600 rows checked, 0 rejected; `price_spikes`, updated by a MERGE that is safe to re-run | [notes](notes/day-03/notes.md) | [Day 3](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-03.md) |
| 4 | Monthly Gold table, a 3-chart dashboard, liquid clustering (200 files to 1), and the `nem_daily` Job with a missing-day check and failure email | [notes](notes/day-04/notes.md) | [Day 4](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-04.md) |
| 5 | Comments and tags on every Silver and Gold table; a reader group that can read Gold only; lineage from raw file to dashboard | [notes](notes/day-05/notes.md) | [Day 5](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-05.md) |
| 6 | The pipeline and Job as an Asset Bundle, deployed by GitHub Actions after the tests pass | [notes](notes/day-06/notes.md) | [Day 6](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-06.md) |
| 7 | This README, the as-built diagram above, and the analysis below | this page | [Day 7](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-07.md) |

**Analysis:** [Why did Victoria's price hit $17,500?](analysis/vic-price-spike.md) A year of data shows spikes are 0.12% of the time but 20% of the spot cost, and that on 12 June prices rose across the whole market at once while demand was high but ordinary, pointing to the supply side.

![Monthly average price and half-hours above $5,000, by region](notes/day-04/dashboard.png)

![Lineage: raw files to Bronze, Silver, Gold and the dashboard](notes/day-05/lineage.png)

## How it is checked
- Every raw row ends up either in the clean table or in a rejected table with a reason. None may disappear.
- The local pipeline and the Day 1 Databricks tables count half-hours above $5,000 in Victoria for April to June 2025, and compare the result with the Australian Energy Regulator's report. Both give 15.
- In Databricks, 6 quality rules check every row. A row that fails one of the first five (missing region, date, demand or price, or a duplicate) goes to `rejected_nem` with its reason, so Bronze = Silver + rejected. The sixth only counts prices outside the market limits, below -$1,000 or above $17,500, so they can be looked at; it doesn't reject them.
- When the `nem_daily` Job runs, it refreshes the pipeline and then checks that every region in Gold has every day from July 2024 to June 2025, each complete. A failure fails the Job and sends an email.
- Tests cover broken dates, missing values, duplicates, negative prices and midnight. They run on every push, and deployment waits for them.

## Run it on Databricks
You need a Databricks workspace (Free Edition works), the Databricks CLI, and the AEMO files in `/Volumes/workspace/grid/raw/price_demand`, and `bronze_nem` loaded once by `notebooks/day02_autoloader.py`. The bundle doesn't do the load itself.

If you already built the pipeline and the Job by hand, bind them before the first deploy, or you get copies: see step 3 of the [Day 6 lab sheet](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-06.md).

```bash
databricks auth login --host <your workspace address>
databricks bundle validate
databricks bundle deploy      # creates the pipeline and the Job
databricks bundle run nem_daily
```

The commands use your default CLI sign-in; add `--profile <name>` to use another. After that, every merge to `main` deploys automatically. GitHub needs two secrets: `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.

## Run it on your laptop
You need Python 3.12 and Java 17 or newer (on a Mac: `brew install python@3.12 openjdk@21`).

```bash
make setup   # install the Python packages
make data    # download three months of AEMO data
make test    # run the tests
make run     # build the tables and check the result
make chart   # draw the chart above
```

## How it is organised
| Folder | Purpose |
|---|---|
| `notebooks/` | Databricks notebooks and the pipeline code, named by day |
| `resources/`, `databricks.yml` | The pipeline and the Job as an Asset Bundle |
| `notes/` | What I built each day, with screenshots |
| `src/energy_insight/` | Cleaning rules, written to run both locally and in Databricks |
| `local/` | Runs the rules on this computer |
| `scripts/` | Downloads the data |
| `tests/` | Tests for the cleaning rules |
| `analysis/` | The $17,500 analysis, its queries and charts |
| `docs/images/` | Diagrams and charts used on this page |

The tables follow three layers: **Bronze** keeps the rows as published, **Silver** holds checked rows, and **Gold** has one row per region and day, per region and month, or per region and half-hour above $5,000.

The [original plan](docs/images/architecture.jpg) shows where the project is going.

## Sources
- Price and demand: Australian Energy Market Operator (AEMO). The data is not stored in this repo; `make data` downloads it.
- Australian Energy Regulator, *Electricity prices above $5,000/MWh, April to June 2025*, CC BY 4.0 AU.

Built by Choiru Zain with Claude as an AI assistant.

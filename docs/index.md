---
title: Energy Insight Lakehouse
---

# Energy Insight Lakehouse

**Why did Victoria's electricity price hit $17,500 per MWh on 12 June 2025?** I built a lakehouse on Databricks to answer that from a year of public market data and the regulator's own report. It goes from raw files to tested Gold tables, then to a dashboard, an AI assistant that cites its sources, Terraform for the platform, and a demand forecast.

[The code](https://github.com/choiruzain/energy-insight-lakehouse-work) · [The 14-day course I designed from it](https://github.com/choiruzain/energy-insight-lakehouse-course) · Choiru Za'in, December 2026

![Price and demand in Victoria on 12 June 2025: the price reaches the $17,500 cap in the evening](images/spike-2025-06-12.png)

## What it found
- **Spikes are rare but expensive.** Prices above $5,000 happened in 0.12% of the year, but made up 20% of the spot cost. [The analysis](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/analysis/vic-price-spike.md)
- **12 June was a whole-market event.** From 5:15 to 8 pm, all five regions traded together, mostly between about $9,000 and $17,500, apart from two brief dips. Victoria's demand was high but ordinary: the next day it was higher, yet the price stayed at or below $1,006. That points to the supply side. The regulator's report names high demand, low wind and power station outages together.
- **The numbers match the regulator.** Victoria had 15 half-hours above $5,000 in April–June 2025, the same count as the Australian Energy Regulator's report.
- **A forecast model barely beats a simple guess.** For next-day peak demand, the model misses by 219.8 MW on average, against 221.9 MW for "tomorrow equals today". That's too small to call better, and I say so.

## How it is built

![As built after Day 6: AEMO files flow through Bronze, the quality pipeline, Silver and Gold to a dashboard; a Job runs it and GitHub Actions deploys it](images/architecture-built.png)

The diagram shows the data pipeline. On top of it:
- **Days 8–10** add the AI assistant: Azure OpenAI, Azure AI Search, and MLflow to evaluate it.
- **Days 11–12** add Terraform for the platform.
- **Day 13** adds the forecast, tracked in MLflow.

The Databricks parts run on Free Edition, and Day 0 on an Always Free Oracle server. The Azure services used are on a free tier or paid from free credit.

## One story per day

Each day: the problem, what I did, and the result. Each "Walkthrough" link opens that day's step-by-step lab sheet.

**Day 0 · A Spark server of my own.**
- **Problem:** learn what a managed platform does for you by running Spark without one.
- **What I did:** installed Apache Spark 4.3 on an Always Free Oracle Cloud server, with a US$0.01 budget alert.
- **Result:** the local pipeline runs on a laptop with `make run`, at no cost.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-00/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-00.md)

**Day 1 · From files to trusted tables.**
- **Problem:** raw market files don't answer questions.
- **What I did:** built Bronze, Silver and Gold tables for Victoria, April–June 2025.
- **Result:** 15 half-hours above $5,000, the same as the regulator's report.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-01/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-01.md)

**Day 2 · Load only what's new.**
- **Problem:** reloading a year of data every day is slow and wasteful.
- **What I did:** set up Auto Loader as a Structured Streaming query, with a checkpoint.
- **Result:** the first run loaded 60 files and 525,600 rows for five regions; the second run added 0.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-02/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-02.md)

**Day 3 · No row lost.**
- **Problem:** bad rows must not quietly disappear or get through.
- **What I did:** built a Lakeflow pipeline with 6 quality rules, then added a MERGE into `price_spikes`.
- **Result:** 525,600 rows were checked and 0 rejected, and each rejected row would keep its reason. The MERGE is safe to re-run: its second run changed nothing.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-03/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-03.md)

**Day 4 · Make it visible and keep it running.**
- **Problem:** people need charts, and someone needs to know when data is missing.
- **What I did:** built a monthly Gold table, a 3-chart dashboard and a Job that checks every region has every day, complete.
- **Result:** clustering cut the table from 200 files to 1, and the Job emails on failure.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-04/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-04.md)

**Day 5 · Who can see what.**
- **Problem:** not everyone should read raw data.
- **What I did:** added comments and tags on every Silver and Gold table, and a reader group limited to Gold.
- **Result:** lineage shows every step from the raw file to the dashboard.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-05/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-05.md)

**Day 6 · Deploy from Git, not by hand.**
- **Problem:** changes clicked together in the workspace aren't reviewed or repeatable.
- **What I did:** made the pipeline and Job an Asset Bundle, deployed by GitHub Actions.
- **Result:** every merge to `main` runs the tests, then deploys only if they pass.

[Notes](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/notes/day-06/notes.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-06.md)

**Day 7 · Explain it.**
- **Problem:** results nobody can read don't help anyone.
- **What I did:** wrote the README, the diagram and the price-spike analysis.
- **Result:** spikes are 0.12% of the time but 20% of the cost, and supply, not demand, drove 12 June.

[Analysis](https://github.com/choiruzain/energy-insight-lakehouse-work/blob/main/analysis/vic-price-spike.md) · [Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-07.md)

**Day 8 · The report becomes data.**
- **Problem:** the tables say *when* prices jumped; the regulator's report says *why*.
- **What I did:** split the 52-page report into chunks and turned each one into a vector with Azure OpenAI, after setting a budget alert first.
- **Result:** 115 chunks and 115 vectors, for less than one cent.

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-08.md)

**Day 9 · Find the right page.**
- **Problem:** an assistant is only as good as the evidence it finds.
- **What I did:** loaded the chunks into a free Azure AI Search index, and compared keyword, vector and hybrid search on five questions.
- **Result:** an index of 115 documents, and a table showing which pages each method found.

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-09.md)

**Day 10 · An assistant that shows its sources.**
- **Problem:** an AI answer that can't be checked isn't worth much.
- **What I did:** built an assistant with two tools. One searches the report; the other runs read-only SQL on three Gold tables, with a checker that blocks anything else. It must cite a table for every number and a page for every reason. Then I evaluated it on 10 questions and logged the results in MLflow.
- **Result:** every answer that needed a source cited one, and every table it cited had really been queried. One of the 10 questions couldn't be answered from the data, and the assistant said so without citing anything. It picked the right tool 9 times out of 10, with no errors.

![The assistant's answer: the numbers cite a Gold table, and the reasons cite report pages](images/10-02-demo-answer.jpg)

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-10.md)

**Day 11 · The platform as code.**
- **Problem:** a platform built by clicking can't be reviewed, repeated or cleanly removed.
- **What I did:** wrote Terraform for an Azure data platform: Data Lake storage, Key Vault, Data Factory and Azure Databricks. In the code, Data Factory reaches the data lake with a managed identity, and the storage account accepts no keys. I checked it with `plan` (8 resources), and on purpose never applied it, which keeps it at $0. Then I applied Terraform for real on Databricks.
- **Result:** a schema, a volume and a secret scope, all created by code.

![Azure credit before: A$301.36 available, 0.00% used](images/11-01-credit-before.jpg)

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-11.md)

**Day 12 · The pipeline as code.**
- **Problem:** the job should come from Git too, and be removed cleanly afterwards.
- **What I did:** wrote a Data Factory pipeline in Terraform: copy five files, then start the build (`plan`, 14 resources). Then I ran the same two steps for real as a Terraform-defined Databricks job, and destroyed everything afterwards.
- **Result:** the job built 150 daily rows, matching the Day 4 table exactly, then `destroy` removed all 6 resources. The Azure credit was the same after as before: nothing spent.

![The Terraform job: land, then build, both succeeded on serverless compute](images/12-01-job-run.jpg)

![Azure credit after: still A$301.36, 0.00% used](images/12-02-credit-after.jpg)

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-12.md)

**Day 13 · Forecast tomorrow's peak, honestly.**
- **Problem:** can a model forecast tomorrow's peak demand better than "same as today"?
- **What I did:** built features from past days only and split the data by date, so the model never sees the future. I compared three methods on 450 forecasts in MLflow.
- **Result:** the model's average miss was 219.8 MW, against 221.9 MW for "same as today" and 282.3 MW for "same weekday last week". It's much better in Queensland and worse in Victoria. Overall it isn't clearly better, and knowing that is the useful result.

![MLflow: average error per region for the three forecasting methods](images/13-02-mlflow-compare.jpg)

[Walkthrough](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-13.md)

**Day 14 · Tell the story.** This page.

## What it cost

| Part | Cost |
|---|---|
| Databricks Free Edition (Days 0–13) | $0 |
| Oracle Cloud server (Day 0) | $0, Always Free |
| Azure OpenAI and AI Search (Days 8–10) | a few cents, paid from free credit; AI Search on the Free tier |
| Azure platform (Days 11–12) | $0: planned with Terraform, never applied |

## Limits
- The data covers July 2024 to June 2025, and one regulator report.
- The assistant checks that each cited table was queried and each page was returned by search. It doesn't check that the page says what the answer claims. The evaluation has only 10 questions.
- The forecast has no weather data, and its test covers only April to June 2025.
- The Azure platform and pipeline are proven by `plan`, not by a live run.

## Sources
- Price and demand data: Australian Energy Market Operator (AEMO), aggregated price and demand files.
- Australian Energy Regulator, *Electricity prices above $5,000/MWh, April to June 2025*.

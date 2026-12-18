# Day 1 notes: Databricks and Unity Catalog basics

**Proof:** https://github.com/choiruzain/energy-insight-lakehouse-work/commit/c58a75bf3ffc4f0a5adea02735b69b971a2ef306

## What I built
Bronze, Silver and Gold tables in Databricks from AEMO price and demand data for Victoria, April to June 2025. The result matches the regulator's report: 15 half-hours above $5,000/MWh.

## What I learned
- A table name is better than a path because Unity Catalog remembers where the files are, what the columns are and who can use the table. The name itself carries information.
- We keep rejected rows because we want to be sure no row disappears without us knowing.
- We used half-hour averages because the AER counts half-hours by their average price. We want to compare apples with apples, so it is fair.

## What went wrong and how I fixed it
My notebook worked at first only because old variables were still in memory. With Claude's help, I fixed it by moving the cell below the one that creates its variables, then running the whole notebook again.

## Screenshots
No rows were lost: Bronze = Silver + Rejected.

![Row counts: bronze 26208, silver 26208, rejected 0](05-counts.png)

The five days with the highest prices, from the Gold table.

![Gold table, top five days by maximum price, led by 12 June 2025 at 17500](06-gold-top5.png)

The check against the AER report.

![Query result: 15 half-hours above 5000](07-aer-match.png)

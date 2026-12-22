# Day 5 notes: governance in Unity Catalog

**Proof:** the commit link is added to the Day 5 Issue after the merge.

## What I built
- Comments on four tables (Silver and three Gold) and five key columns, so anyone opening them in the Catalog knows what they hold and in which units.
- Tags: `source = AEMO` and `layer = silver/gold` on each table, and `pii = false` on every `region` column.
- An account group `nem_readers` with no members and no workspace access. It has `SELECT` on the three Gold tables only. A check shows no access to Bronze, Silver or rejected rows.
- The lineage graph from the raw AEMO files to the monthly Gold table and the dashboard. It also showed a forgotten practice table from Day 3.

## What I learned
*(Write 3 to 5 sentences in your own words.)*

## Screenshots
![silver_nem in the Catalog with its description, column comments and pii tag](comments.jpg)

![Eight table tags and four column tags](tags.jpg)

![nem_readers can read the three Gold tables and nothing else](grants.jpg)

![Lineage from the raw volume to Bronze, Silver, Gold and the dashboard](lineage.png)

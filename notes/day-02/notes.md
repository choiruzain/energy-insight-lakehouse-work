# Day 2 notes: Bronze ingestion with Auto Loader

**Proof:** https://github.com/choiruzain/energy-insight-lakehouse-work/commit/518d633dee25de1677eadd1f66fe148f84026fe7

## What I built
A Bronze Delta table, `workspace.grid.bronze_nem`, loaded with Auto Loader from 60 AEMO files: five regions, July 2024 to June 2025. The first run loaded 525,600 rows. The second run added 0 files and 0 rows. A small test checks the saved column names and types.

## What I learned
- Auto Loader keeps a list of the files it has already loaded, by location and name. If a file is on the list, it skips it.
- I counted the different file names and the total rows. If the files were loaded twice, there would still be 60 names, but the rows would double.
- The older version of the table has one row less, because it was saved before I added the test row. I can still read it after the table changes.

## What went wrong and how I fixed it
Nothing went wrong today. I checked the final count after removing the test row, and it was back to 525,600.

## Screenshots
The first load: 60 files, 525,600 rows and five regions.

![First load: 60 files, 525600 rows and one sample row for each region](02-first-load.png)

The second load added nothing.

![Second run: 0 new files and 0 new rows](03-second-run.png)

The older version next to the current table, with the test row added.

![Before: 525600 rows. Now: 525601 rows](04-old-and-new.png)

The history after removing the test row.

![525600 rows, with DELETE as version 4 above WRITE as version 3](04-history.png)

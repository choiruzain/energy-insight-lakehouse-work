# Databricks notebook source
import requests

targets = { "AEMO price files": "https://aemo.com.au/aemo/data/nem/priceanddemand/PRICE_AND_DEMAND_202506_VIC1.csv","Azure management": "https://management.azure.com", }

# Try each site for up to 15 seconds and print whether it answered

for name, url in targets.items():

    try:

        r = requests.get(url, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
        print(f"{name:20} reached, HTTP {r.status_code}") 
    
    except Exception as e:

        print(f"{name:20} BLOCKED: {type(e).__name__}")

# COMMAND ----------

# Daily average demand and price across the quarter
daily = (silver.groupBy(F.date_trunc("day", "settlement_ts").alias("day"))
    .agg(F.round(F.avg("demand_mw"), 1).alias("avg_demand_mw"),
         F.round(F.avg("price_mwh"), 2).alias("avg_price_mwh"))
    .orderBy("day"))

display(daily)

# COMMAND ----------

# requests fetches web pages
import requests

# Where the files go (the volume from step 2) and where they come from
VOLUME = "/Volumes/workspace/grid/raw"
BASE = "https://www.aemo.com.au/aemo/data/nem/priceanddemand/"

# One file per month: April, May and June 2025, Victoria (VIC1)
for month in ["202504", "202505", "202506"]:
    name = f"PRICE_AND_DEMAND_{month}_VIC1.csv"

    # Download the file (wait up to 60 seconds)
    data = requests.get(BASE + name, timeout=60, headers={"User-Agent": "Mozilla/5.0"}).content

    # Stop if AEMO sent something other than the expected CSV (an error page, say)
    assert data.startswith(b"REGION,SETTLEMENTDATE"), f"{name}: not the expected CSV"

    # Save it in the volume, exactly as downloaded
    with open(f"{VOLUME}/{name}", "wb") as f:
        f.write(data)
    print(name, len(data) // 1024, "KB")

# COMMAND ----------

# in a new cell, lists three ﬁles of about 400 KB each.

display(dbutils.fs.ls("/Volumes/workspace/grid/raw/"))
# files = dbutils.fs.ls("/Volumes/workspace/grid/raw/")
# about_400kb = [f for f in files if 380*1024 <= f.size <= 420*1024][:3]
# display(about_400kb)

# COMMAND ----------

display(spark.read.csv("/Volumes/workspace/grid/raw/", header=True).limit(5))

# COMMAND ----------

# Spark's column functions (F) and windows, used in this and later steps
from pyspark.sql import functions as F, Window

# All three monthly files in the volume: * matches 202504, 202505 and 202506
RAW = "/Volumes/workspace/grid/raw/PRICE_AND_DEMAND_*_VIC1.csv"

# The five columns in AEMO's files, in order
COLUMNS = ["REGION", "SETTLEMENTDATE", "TOTALDEMAND", "RRP", "PERIODTYPE"]

# Read every column as text (STRING), so no row can fail to load,
# and add the name of the file each row came from
bronze = (
    spark.read.csv(RAW, header=True,
                   schema=", ".join(f"{c} STRING" for c in COLUMNS))
    .select(*COLUMNS, F.col("_metadata.file_name").alias("source_file"))
)

# Save it as a Delta table registered in Unity Catalog, replacing any earlier copy
bronze.write.mode("overwrite").saveAsTable("workspace.grid.bronze_price_demand")

# Count the rows in the saved table
print(spark.table("workspace.grid.bronze_price_demand").count())

# COMMAND ----------

# Cast the bronze text columns to numbers and summarise each month
silver = (spark.table("workspace.grid.bronze_price_demand")
    .withColumn("settlement_ts", F.to_timestamp("SETTLEMENTDATE", "yyyy/MM/dd HH:mm:ss"))
    .withColumn("demand_mw", F.col("TOTALDEMAND").cast("double"))
    .withColumn("price_mwh", F.col("RRP").cast("double"))
    .withColumn("month", F.date_trunc("month", "settlement_ts")))

monthly = (silver.groupBy("month")
    .agg(F.count("*").alias("intervals"),
         F.round(F.avg("demand_mw"), 1).alias("avg_demand_mw"),
         F.round(F.avg("price_mwh"), 2).alias("avg_price_mwh"),
         F.round(F.min("price_mwh"), 2).alias("min_price_mwh"),
         F.round(F.max("price_mwh"), 2).alias("max_price_mwh"))
    .orderBy("month"))

display(monthly)

# COMMAND ----------

b = spark.table("workspace.grid.bronze_price_demand")

typed = b.select(
    F.col("REGION").alias("region"),
    # AEMO writes 2025/06/12 18:05:00. Market time has no time zone, so TIMESTAMP_NTZ keeps it as written.
    F.expr(r"""
        CASE WHEN SETTLEMENTDATE RLIKE '^[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}$'
             THEN try_cast(replace(SETTLEMENTDATE, '/', '-') AS TIMESTAMP_NTZ)
        END
    """).alias("interval_end"),
    F.expr("try_cast(TOTALDEMAND AS DOUBLE)").alias("demand_mw"),
    F.expr("try_cast(RRP AS DOUBLE)").alias("price"),
    "source_file",
)

reason = (
    F.when(F.col("region").isNull(), "missing region")
    .when(F.col("interval_end").isNull(), "bad date")
    .when(F.col("demand_mw").isNull(), "missing demand")
    .when(F.col("price").isNull(), "missing price")
)
labelled = typed.withColumn("reject_reason", reason)

# The second copy of the same region and interval is a duplicate. Only good rows compete.
copy = F.row_number().over(
    Window.partitionBy("region", "interval_end", F.col("reject_reason").isNull())
    .orderBy("source_file", "demand_mw", "price")
)

checked = (
    labelled.withColumn("n", copy)
    .withColumn(
        "reject_reason",
        F.when(F.col("reject_reason").isNull() & (F.col("n") > 1), "duplicate")
        .otherwise(F.col("reject_reason")),
    )
    .drop("n")
)

# AEMO labels each interval by its END: the interval ending 00:00 belongs to the day before.
start = F.expr("interval_end - INTERVAL 5 MINUTES")
silver = (
    checked.where("reject_reason IS NULL")
    .drop("reject_reason")
    .withColumn("market_day", F.to_date(start))
    .withColumn("half_hour", F.hour(start) * 2 + F.floor(F.minute(start) / 30))
)

silver.write.mode("overwrite").saveAsTable("workspace.grid.silver_price_demand")
checked.where("reject_reason IS NOT NULL").write.mode("overwrite").saveAsTable("workspace.grid.rejected_price_demand")

# COMMAND ----------

counts = {
    t: spark.table(f"workspace.grid.{t}").count()
    for t in ["bronze_price_demand", "silver_price_demand", "rejected_price_demand"]
}
print(counts)

assert counts["bronze_price_demand"] == counts["silver_price_demand"] + counts["rejected_price_demand"]

# COMMAND ----------

# Build five test rows in memory only (nothing is saved to Unity Catalog)
cols = ["REGION", "SETTLEMENTDATE", "TOTALDEMAND", "RRP", "source_file"]

sample = spark.createDataFrame(
    [
        ("VIC1", "not a date", "5000", "100", "bad.csv"),
        ("VIC1", "2025/06/12 18:05:00", "5000", "abc", "bad.csv"),
        ("VIC1", "2025/06/12 18:05:00", None, "100", "bad.csv"),
        ("VIC1", "2025/06/12 18:05:00", "5000", "100", "a.csv"),
        ("VIC1", "2025/06/12 18:05:00", "5000", "100", "b.csv"),
    ],
    cols,
)

# Apply the same typing, rejection and duplicate rules as Step 6
date_sql = (
    r"CASE WHEN SETTLEMENTDATE RLIKE '^[0-9]{4}/[0-9]{2}/[0-9]{2} "
    r"[0-9]{2}:[0-9]{2}:[0-9]{2}$' THEN "
    r"try_cast(replace(SETTLEMENTDATE, '/', '-') AS TIMESTAMP_NTZ) END"
)

s_typed = sample.select(
    F.col("REGION").alias("region"),
    F.expr(date_sql).alias("interval_end"),
    F.expr("try_cast(TOTALDEMAND AS DOUBLE)").alias("demand_mw"),
    F.expr("try_cast(RRP AS DOUBLE)").alias("price"),
    "source_file",
)

s_reason = (
    F.when(F.col("region").isNull(), "missing region")
    .when(F.col("interval_end").isNull(), "bad date")
    .when(F.col("demand_mw").isNull(), "missing demand")
    .when(F.col("price").isNull(), "missing price")
)
s_lab = s_typed.withColumn("reject_reason", s_reason)

s_win = Window.partitionBy(
    "region", "interval_end", F.col("reject_reason").isNull()
).orderBy("source_file", "demand_mw", "price")

s_checked = (
    s_lab.withColumn("n", F.row_number().over(s_win))
    .withColumn(
        "reject_reason",
        F.when(
            F.col("reject_reason").isNull() & (F.col("n") > 1),
            "duplicate",
        ).otherwise(F.col("reject_reason")),
    )
    .drop("n")
)

# Show the four rejected rows and the reason each was caught
display(s_checked.where("reject_reason IS NOT NULL"))

# COMMAND ----------

# Check the sample counts: 5 bronze = 1 silver + 4 rejected
s_counts = {
    "bronze": sample.count(),
    "silver": s_checked.where("reject_reason IS NULL").count(),
    "rejected": s_checked.where("reject_reason IS NOT NULL").count(),
}
print(s_counts)

assert s_counts["bronze"] == s_counts["silver"] + s_counts["rejected"]

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.grid.gold_daily AS
# MAGIC SELECT
# MAGIC     region,
# MAGIC     market_day,
# MAGIC     count(*)                AS intervals,
# MAGIC     round(avg(price), 2)    AS avg_price,
# MAGIC     max(price)              AS max_price,
# MAGIC     max(demand_mw)          AS peak_demand_mw,
# MAGIC     count_if(price > 5000)  AS intervals_over_5000
# MAGIC FROM workspace.grid.silver_price_demand
# MAGIC GROUP BY region, market_day;
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.grid.gold_daily
# MAGIC ORDER BY max_price DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql 
# MAGIC SELECT count(*) AS half_hours_over_5000 FROM (
# MAGIC
# MAGIC SELECT market_day, half_hour, avg(price) AS avg_price
# MAGIC
# MAGIC FROM workspace.grid.silver_price_demand
# MAGIC
# MAGIC WHERE region = 'VIC1' AND market_day BETWEEN '2025-04-01' AND '2025-06-30'
# MAGIC
# MAGIC GROUP BY market_day, half_hour ) WHERE avg_price > 5000;

# COMMAND ----------

# MAGIC %md
# MAGIC # Victorian electricity prices and demand, April–June 2025
# MAGIC
# MAGIC Average wholesale electricity prices in Victoria more than tripled in June 2025. The month averaged $264.60/MWh — roughly 3.5 times the April ($74.76) and May ($78.04) averages — and the highest single 5-minute price in the quarter, $17,500/MWh, occurred in June. Over the same period average demand climbed 32%, from 4,457 MW in April to 5,869 MW in June. The findings below come from 26,208 five-minute trading intervals for the VIC1 region, ingested from AEMO's public price-and-demand files into the lakehouse table `workspace.grid.bronze_price_demand`. :citation[notebook_cell.8a0085a1-20be-4509-940e-8aa137b1726c]
# MAGIC
# MAGIC ## June brought a severe price spike
# MAGIC
# MAGIC The quarter's price story is a story of one month. April and May averaged about $75–78 per MWh, but June averaged $264.60. The worst days were 12 June, with a daily average of $1,786.18/MWh, and 26 June, at $2,048.73/MWh, with 11 June not far behind at $603.84/MWh. :citation[notebook_cell.e6c956c9-10df-4ace-a5f2-d9160d391cfc]
# MAGIC
# MAGIC The daily average price stayed in a narrow band through April and May before the June spikes lifted it far above anything seen earlier in the quarter.
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/e6c956c9-10df-4ace-a5f2-d9160d391cfc/visualization/2a0ac58c-1ebb-406e-a008-c508ef8d0ac2
# MAGIC :::
# MAGIC
# MAGIC The monthly summary shows the same picture at a glance, including the sharp jump in both the average and the maximum price in June:
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/8a0085a1-20be-4509-940e-8aa137b1726c/result/0
# MAGIC :::
# MAGIC
# MAGIC ## Demand rose steadily through the quarter
# MAGIC
# MAGIC Average demand grew every month: 4,456.8 MW in April, 5,035.5 MW in May and 5,869.3 MW in June — a 32% rise from April to June. The two series move together: the quarter's highest-demand days, above 6,500 MW, fall in the second half of June, alongside the sharpest price spikes. :citation[notebook_cell.8a0085a1-20be-4509-940e-8aa137b1726c]
# MAGIC
# MAGIC :::{embed}
# MAGIC notebook-output/v1/cell/e6c956c9-10df-4ace-a5f2-d9160d391cfc/visualization/3cae7e0e-9a26-44e6-b6ab-395a28e86a31
# MAGIC :::
# MAGIC
# MAGIC ## Prices also went negative
# MAGIC
# MAGIC Before the June spike, the market dipped the other way: daily average prices fell below zero on three consecutive days in early May — 4 May (−$8.59/MWh), 5 May (−$9.30/MWh) and 6 May (−$3.48/MWh) — and again on 26 May (−$3.44/MWh). The cheapest single 5-minute interval in the quarter was −$62.95/MWh in May. :citation[notebook_cell.e6c956c9-10df-4ace-a5f2-d9160d391cfc]
# MAGIC
# MAGIC ## Data and pipeline
# MAGIC
# MAGIC Three monthly CSV files for the VIC1 region — April, May and June 2025, about 388–400 KB each — were downloaded from AEMO's price-and-demand archive into the Unity Catalog volume `/Volumes/workspace/grid/raw`. :citation[notebook_cell.bb881c7d-76de-4649-ac30-548f28cebd08] All 26,208 rows were then loaded into the bronze Delta table `workspace.grid.bronze_price_demand` with every column stored as text, preserving the raw data exactly as published. :citation[notebook_cell.fdd97e97-0bd2-4a63-90ba-27803f9022a5] The analysis above casts demand (MW) and price ($/MWh) to numbers and aggregates them by month and day. :citation[notebook_cell.8a0085a1-20be-4509-940e-8aa137b1726c]
# MAGIC
# MAGIC ## Scope and limitations
# MAGIC
# MAGIC * The data covers a single region (VIC1) and one quarter, 1 April to 30 June 2025. The June file also carries the single midnight interval of 1 July, which appears as its own one-interval row in the monthly summary and is not part of the quarterly comparisons.
# MAGIC * Prices are 5-minute trading values (RRP in $/MWh) and demand is total sent-out demand in MW, as published in AEMO's five-column file format. :citation[notebook_cell.fdd97e97-0bd2-4a63-90ba-27803f9022a5]
# MAGIC * With only one quarter of data, the June spike can be described but not yet compared against other seasons or years.

# Databricks notebook source
# Set the catalogue and schema
grid = "workspace.grid."

# Count the Bronze records from Day 2
print(spark.table(grid + "bronze_nem").count())

# Confirm that all expected records are present
assert spark.table(grid + "bronze_nem").count() == 525600

# COMMAND ----------

# Cell 2 — Create the practice Bronze table

# Import Spark functions
from pyspark.sql import functions as F

# Define two imaginary source files
a = "practice_a.csv"
b = "practice_b.csv"

# Define a common settlement time
t = "2025/06/12 00:05:00"

# Create seven practice records
rows = [
    ("VIC1", t, "5000", "80", "TRADE", a),
    ("VIC1", t, "5000", "80", "TRADE", b),
    ("VIC1", "2025/02/30 00:05:00", "5000", "80", "TRADE", a),
    ("VIC1", t, None, "80", "TRADE", a),
    ("VIC1", t, "5000", "abc", "TRADE", a),
    (None, t, "5000", "80", "TRADE", a),
    ("VIC1", "2025/06/12 00:35:00", "5100", "20000", "TRADE", a),
]

# Define the same column types as Day 2
schema = (
    "REGION STRING, SETTLEMENTDATE STRING, TOTALDEMAND STRING, "
    "RRP STRING, PERIODTYPE STRING, source_file STRING"
)

# Create a Spark DataFrame
practice = spark.createDataFrame(rows, schema)

# Add the ingestion timestamp
practice = practice.withColumn("loaded_at", F.current_timestamp())

# Save the separate practice table
practice.write.mode("overwrite").saveAsTable(
    grid + "bronze_nem_practice"
)

# Count the saved records
print(spark.table(grid + "bronze_nem_practice").count())

# Check it worked. You should see:

# 7

# COMMAND ----------

## Step 3a — Investigate rejected records

# Keep the pipeline connected to the practice data.


# Set the catalogue and schema
grid = "workspace.grid."

# Count records in each view
def reconcile():
    names = ["checked_nem", "silver_nem", "rejected_nem"]

    checked, silver, rejected = [
        spark.table(grid + n).count() for n in names
    ]

    # Display the counts
    print(checked, silver, rejected)

    # Confirm no records have disappeared
    assert checked == silver + rejected

    return checked, silver, rejected

# Verify the expected practice results
assert reconcile() == (7, 2, 5)

# Show why records were rejected
spark.table(grid + "rejected_nem") \
    .groupBy("reject_reason").count().show()

# Show the surviving records
spark.table(grid + "silver_nem") \
    .select("source_file", "price").show()

# COMMAND ----------

# Read the saved views and print exact counts
grid = "workspace.grid."
names = ["checked_nem", "silver_nem", "rejected_nem"]

counts = [spark.table(grid + name).count() for name in names]
print(*counts)

# Verify the expected real-data counts
assert counts == [525600, 525600, 0]

# Read the Gold materialised view
gold = spark.table(grid + "gold_daily_nem")

# Count days by region and number of intervals
gold.groupBy("region", "intervals").count().show()

# Verify the total number of Gold rows
days = gold.count()
print(days, "Gold rows")
assert days == 1825

# Verify every day contains 288 intervals
assert gold.where("intervals <> 288").count() == 0


# COMMAND ----------

# Create the target only after checking the real input.
assert spark.table(grid + "silver_nem").count() == 525600

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.grid.price_spikes (
    region STRING, market_day DATE, half_hour BIGINT, avg_price DOUBLE
) USING DELTA
""")

# COMMAND ----------

# Run this cell twice. Average decimal prices for repeatable sums.
assert spark.table(grid + "silver_nem").count() == 525600

display(spark.sql("""
MERGE INTO workspace.grid.price_spikes AS t
USING (
    SELECT region, market_day, half_hour,
           CAST(avg(CAST(price AS DECIMAL(20,8))) AS DOUBLE) AS avg_price
    FROM workspace.grid.silver_nem
    GROUP BY region, market_day, half_hour
    HAVING avg_price > 5000
) AS s
ON t.region = s.region
AND t.market_day = s.market_day
AND t.half_hour = s.half_hour
WHEN MATCHED AND t.avg_price <> s.avg_price
    THEN UPDATE SET avg_price = s.avg_price
WHEN NOT MATCHED THEN INSERT *
"""))

# COMMAND ----------

# Compare the year with the Victorian quarter from Day 1.
spikes = spark.table(grid + "price_spikes")
spikes.groupBy("region").count().orderBy("region").show()
print(spikes.count())
vic = spikes.where("region = 'VIC1'").where(
    "market_day BETWEEN DATE '2025-04-01' AND DATE '2025-06-30'"
)
print(vic.count())
assert spikes.count() == 154 and vic.count() == 15
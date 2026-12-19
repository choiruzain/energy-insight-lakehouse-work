# Databricks notebook source
# Set the destination folder
FOLDER = "/Volumes/workspace/grid/raw/price_demand"

# Create the folder if it does not exist
dbutils.fs.mkdirs(FOLDER)

# COMMAND ----------

# Import the required libraries
import os
import requests

# Set the AEMO download address
BASE = "https://www.aemo.com.au/aemo/data/nem/priceanddemand/"

# Generate the months from July 2024 to June 2025
MONTHS = [f"2024{m:02d}" for m in range(7, 13)]
MONTHS += [f"2025{m:02d}" for m in range(1, 7)]

# Define the five NEM regions
REGIONS = ["NSW1", "QLD1", "SA1", "TAS1", "VIC1"]

# Download each month for every region
for month in MONTHS:
    for region in REGIONS:

        # Construct the filename and destination
        name = f"PRICE_AND_DEMAND_{month}_{region}.csv"
        path = f"{FOLDER}/{name}"

        # Skip files already downloaded
        if os.path.exists(path):
            continue

        # Download the CSV file
        response = requests.get(
            BASE + name,
            timeout=60,
            headers={"User-Agent": "Mozilla/5.0"}
        )

        # Check that the download succeeded
        response.raise_for_status()
        data = response.content

        # Check that the response contains the expected CSV header
        assert data.startswith(b"REGION,SETTLEMENTDATE"), name

        # Save the original file
        with open(path, "wb") as f:
            f.write(data)

    # Show progress after completing each month
    print(month, "done")

# COMMAND ----------

## 1d. Verify the downloaded data
# Count the downloaded files
print(len(os.listdir(FOLDER)), "files")

# Count all data rows using Spark
print(spark.read.csv(FOLDER, header=True).count(), "rows")

# COMMAND ----------

# 2a. Set the names

# Set the folder again, in case Databricks restarted since step 1
FOLDER = "/Volumes/workspace/grid/raw/price_demand"

# Use a separate table and state for this stream
from pyspark.sql import functions as F

TABLE = "workspace.grid.bronze_nem"
STATE = "/Volumes/workspace/grid/raw/day02_state"
COLUMNS = ["REGION", "SETTLEMENTDATE", "TOTALDEMAND", "RRP", "PERIODTYPE"]

# It prints nothing.

# COMMAND ----------

# 2b. Define the load

# Define the job once so both runs use exactly the same settings
def load_bronze():
    # Read the header and remember the CSV schema
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", STATE + "/schema")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .load(FOLDER)
    )

    # Keep the five fields, the file name and the time we loaded it
    bronze = raw.select(
        *COLUMNS,
        F.col("_metadata.file_name").alias("source_file"),
        F.current_timestamp().alias("loaded_at"),
    )

    # Append the available data, then wait for the stream to finish
    query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", STATE + "/checkpoint")
        .trigger(availableNow=True)
        .toTable(TABLE)
    )
    query.awaitTermination()

# This prints nothing too, because it only defines the job.

# COMMAND ----------

# 2c. Run the load once

# Start the first load
load_bronze()

# COMMAND ----------

# Count distinct file names and all rows in the saved table
def totals():
    return spark.table(TABLE).agg(
        F.countDistinct("source_file").alias("files"),
        F.count("*").alias("rows"),
    ).first()

# Check the totals and inspect one row from each region
before = totals()
print(before.files, before.rows)
display(spark.table(TABLE).dropDuplicates(["REGION"]))

# COMMAND ----------

# 3a. Run the same load again in a new cell:

# Run the same load against the same 60 files
load_bronze()

# COMMAND ----------

# 3b. Compare the totals in another new cell:

# Measure what the second run added
after = totals()
print(after.files - before.files, "new files")
print(after.rows - before.rows, "new rows")
assert tuple(before) == tuple(after) == (60, 525600)

# COMMAND ----------

# 4a. Note the current version

# Show recent writes and remember the latest version before the test
history = spark.sql(f"DESCRIBE HISTORY {TABLE}")
display(history.select("version", "timestamp", "operation").limit(5))
old = history.select("version").first()[0]
print("Keep version", old)

# COMMAND ----------

# 4b. Add one test row. Run this once only:

# Add just one marked row, leaving all five AEMO fields empty
spark.sql(f"""
    INSERT INTO {TABLE} (source_file, loaded_at)
    VALUES ('__day02_demo__', current_timestamp())
""")

# COMMAND ----------

# 4c. Compare the two versions

# Read the earlier snapshot and today's table side by side
display(spark.sql(f"""
    SELECT 'before' AS snapshot, count(*) AS rows_seen
    FROM {TABLE} VERSION AS OF {old}
    UNION ALL
    SELECT 'now', count(*) FROM {TABLE}
"""))

# COMMAND ----------

# 4d. Remove the test row. Don't skip this one, even if 4c gave an error:

# Remove only the demonstration row, even if you inserted it twice
spark.sql(f"DELETE FROM {TABLE} WHERE source_file = '__day02_demo__'")

# COMMAND ----------

# 4e. Check the table is back to normal

# Verify the restored count and show the latest operations
assert spark.table(TABLE).count() == 525600
print("525600 rows")
display(spark.sql(f"DESCRIBE HISTORY {TABLE}")
        .select("version", "operation").limit(5))

# COMMAND ----------

# Print the saved column names and types as one line of JSON

import json

print(json.dumps(spark.table(TABLE).dtypes))
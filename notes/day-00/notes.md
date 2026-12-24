# Day 0 notes: Spark on my own cloud server (optional day)

**Walkthrough:** [Day 0 in the course](https://github.com/choiruzain/energy-insight-lakehouse-course/blob/main/docs/labs/day-00.md)

## What I built
An Always Free virtual machine on Oracle Cloud (Ubuntu 24.04, 1 OCPU, 1 GB memory, Melbourne region) with a budget alert that emails me once spending passes US$0.01. I connected by SSH, added 2 GB of swap so Spark fits in 1 GB of memory, installed Apache Spark 4.3.0 and ran a first job: counting 1,000,000 numbers by their last digit, 100,000 each. Done on 16 December 2026.

This is the "infrastructure as a service" way: I manage the server, the network and Spark myself. From Day 1 the project uses Databricks, where the platform runs Spark for me. On a laptop, `make run` runs the project's local pipeline with Spark and Delta Lake.

## Screenshots
The VM running (address and IDs blacked out).

![spark-vm Running, with the OCID, compartment and IP blacked out](01-vm-running.png)

Swap on, so Spark fits in the 1 GB VM.

![free -h: Mem total 952Mi, Swap total 2.0Gi](02-swap-on.png)

Spark working: each digit counted 100,000 times.

![hello_spark.py output: Spark 4.3.0 on 2 cores, digits 0 to 9 each 100000, then Done](03-spark-working.png)

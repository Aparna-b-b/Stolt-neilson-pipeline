# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/setup/config

# COMMAND ----------

# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/utils/ingestion_track

# COMMAND ----------

tables = ["orb1"]
for table in tables:
    ingest_to_bronze(table)

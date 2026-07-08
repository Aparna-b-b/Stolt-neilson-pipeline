# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/setup/config

# COMMAND ----------

# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/utils/transformations

# COMMAND ----------

tables = ["cargo_log"]

# COMMAND ----------

run_silver()
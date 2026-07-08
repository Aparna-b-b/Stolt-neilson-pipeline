# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/setup/config

# COMMAND ----------

from pyspark.sql.functions import *
import re
import builtins
import uuid

# COMMAND ----------

BRONZE_DB = "bronze_db"
META_DB = "meta"
TRACKER_TABLE = "tracker_table"
source_system = config["source_system"]
base_path = config["base_path"]


# COMMAND ----------

spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {META_DB}")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {TRACKER_TABLE}(
    source_system STRING,
    table_name STRING,
    level STRING,
    last_checkpoint STRING,
    processed_at TIMESTAMP)""")


def get_last_checkpoint(source_system, table_name, level):
    row = spark.sql(f"""
        SELECT last_checkpoint FROM {TRACKER_TABLE}
        WHERE source_system = '{source_system}'
          AND table_name = '{table_name}'
          AND level = '{level}'
        ORDER BY processed_at DESC
        LIMIT 1""").first()
    return set(row["last_checkpoint"].split(",")) if row and row["last_checkpoint"] else set()


def update_tracker(source_system, table_name, level, all_ingested_files):
    checkpoint_str = ",".join(sorted(all_ingested_files))
    spark.sql(f"""
    INSERT INTO {TRACKER_TABLE} 
    (source_system, table_name, level, last_checkpoint, processed_at)
    VALUES (
        '{source_system}',
        '{table_name}',
        '{level}',
        '{checkpoint_str}',
        current_timestamp())""")

# COMMAND ----------

def list_all_files(path):
    files = []
    for item in dbutils.fs.ls(path):
        if item.isDir():
            files.extend(list_all_files(item.path))
        else:
            files.append(item.path)
    return files

# COMMAND ----------

def ingest_to_bronze(table_name):
    batch_id = str(uuid.uuid4())
    path = base_path + table_name + "/"
    target_table = f"{BRONZE_DB}.{table_name}"
    already_ingested = get_last_checkpoint(source_system, table_name, "bronze")
    all_files = list_all_files(path)
    new_files = [f for f in all_files if f not in already_ingested]

    if not new_files:
        print(f"no new files {table_name}")
        return

    df_raw = (
        spark.read.option("multiLine", "true")
        .option("mode", "permissive").json(new_files)
        .withColumn("file_path", col("_metadata.file_path"))
        .withColumn("imo_number", regexp_extract(col("file_path"), r'(\d+)output', 1))
    )

    df_bronze = (df_raw.withColumn("_ingested_at", current_timestamp())
        .withColumn("_batch_id", lit(batch_id))
    )

    if not spark.catalog.tableExists(target_table):
        (df_bronze.writeTo(target_table)
            .using("delta").create())
    else:
        (df_bronze.writeTo(target_table).append())
    update_tracker(source_system, table_name, "bronze", already_ingested.union(new_files))

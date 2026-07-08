# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/setup/config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import uuid
from pyspark.sql.functions import expr

# COMMAND ----------

SILVER_DB ="silver_db"
GOLD_DB = "gold_db"
TRACKER_TABLE = "tracker_table"
source_system = config["source_system"]
tables = ["orb1_flattened", "orb2_flattened", "grb1_flattened", "cargo_log_flattened"]

# COMMAND ----------

spark.sql(f"create table if not exists {GOLD_DB}")
def get_gold_checkpoint(table_name):
    row = spark.sql(f"""
        SELECT last_checkpoint FROM {TRACKER_TABLE}WHERE source_system = '{source_system}'
        AND table_name = '{table_name}'AND level = 'gold'
        ORDER BY processed_at DESC LIMIT 1
    """).first()
    return row["last_checkpoint"] if row else None


def update_gold_checkpoint(table_name, checkpoint_ts):
    spark.sql(f"""
        INSERT INTO {TRACKER_TABLE}
            (source_system, table_name, level, last_checkpoint, processed_at)
        VALUES (
            '{source_system}', '{table_name}', 'gold',
            '{checkpoint_ts}', current_timestamp())
    """)

# COMMAND ----------

def incremental_silver(table_name):
    df = spark.table(f"{SILVER_DB}.{table_name}_flattened")
    last_ts = get_gold_checkpoint(table_name)
    if last_ts:
        df = df.filter(col("_silver_processed_at") > lit(last_ts))
    return df
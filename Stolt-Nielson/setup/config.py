# Databricks notebook source
bronze_db="stolt-neilson.bronze",
silver_db="stolt-neilson.silver",
gold_db="stolt-neilson.gold",
META_DB = "meta"
tracker_table="meta.etl_tracker",
config = {
    "source_system": "s3",
    "base_path": "s3://stoltnielson/",
    "tables": [
        "cargo_log",
        "grb1",
        "orb1",
        "orb2"
    ],
}


# COMMAND ----------


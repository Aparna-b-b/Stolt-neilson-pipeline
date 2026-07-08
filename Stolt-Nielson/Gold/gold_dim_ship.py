# Databricks notebook source
from pyspark.sql.functions import col, sha2, concat_ws, lit, lower

SILVER_DB = "silver_db"
GOLD_DB = "gold_db"
tables = ["orb1", "orb2", "grb1", "cargo_log"]
ship_dfs = []

for table in tables:
    df=spark.table(f"{SILVER_DB}.{table}_flattened").select("shipId", "shipName", "imo_number")
    ship_dfs.append(df)

ship_df=ship_dfs[0]
for df in ship_dfs[1:]:
    ship_df = ship_df.unionByName(df)

ship_df=ship_df.dropDuplicates(["shipId","imo_number"])
ship_df=ship_df.withColumn("ShipKey",sha2(concat_ws("_",lower(col("shipId")),lower(col("imo_number"))),256))
ship_df=ship_df.select("ShipKey","shipId","shipName","imo_number")
late_row=spark.createDataFrame([("-1","-1","Unknown","-1")],["ShipKey","shipId","shipName","imo_number"])
ship_df=ship_df.unionByName(late_row)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {GOLD_DB}.dim_ship (
    ShipKey STRING,shipId STRING,shipName STRING,imo_number STRING
) USING DELTA""")

ship_df.createOrReplaceTempView("stg_dim_ship")
spark.sql(f"""MERGE INTO {GOLD_DB}.dim_ship AS target
USING stg_dim_ship AS source
ON target.ShipKey = source.ShipKey
WHEN MATCHED THEN UPDATE SET
  target.shipId = source.shipId,
  target.shipName = source.shipName,
  target.imo_number = source.imo_number
WHEN NOT MATCHED THEN INSERT *
""")
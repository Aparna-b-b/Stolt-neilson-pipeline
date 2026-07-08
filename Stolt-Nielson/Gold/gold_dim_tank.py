# Databricks notebook source
from pyspark.sql.functions import sha2, concat_ws, col, lit, explode_outer
from delta.tables import DeltaTable

BRONZE_DB = "bronze_db"
GOLD_DB = "gold_db"
tank_dfs = []
tables = ["orb1", "orb2", "grb1", "cargo_log"]

for table in tables:
    bronze_df=spark.table(f"{BRONZE_DB}.{table}")
    df=bronze_df.select("shipId",explode_outer("activityData").alias("activity"))
    df=df.select("shipId",col("activity.sourceTank").alias("TankId"))
    df=df.withColumn("TankName", col("TankId"))
    tank_dfs.append(df)

tank_df=tank_dfs[0]
for df in tank_dfs[1:]:
    tank_df=tank_df.unionByName(df)
tank_df=tank_df.filter(col("TankId").isNotNull() & col("TankName").isNotNull())
dim_ship=spark.table(f"{GOLD_DB}.dim_ship")
tank_df=(tank_df.join(dim_ship.select("ShipKey","shipId","imo_number"),"shipId","left").dropDuplicates(["shipId", "TankId", "TankName"]))
tank_df=tank_df.withColumn("TankKey",sha2(concat_ws("||",col("shipId"),col("TankId"),col("TankName")),256))
tank_dim_df=tank_df.select("TankKey","ShipKey","shipId","TankId","TankName","imo_number")

late_row=spark.createDataFrame([("c6c044cbcf00ccb0c80d8fa2445c5a92c2fd78aacfdeda1d48ba8c70c81e64e5","-1","-1","-1","unknown","unknown")],["TankKey","ShipKey","shipId","TankId","TankName","imo_number"])
tank_dim_df=tank_dim_df.unionByName(late_row)

dim_tank_table=f"{GOLD_DB}.dim_tank"
if spark.catalog.tableExists(dim_tank_table):
    delta_table=DeltaTable.forName(spark, dim_tank_table)
    delta_table.alias("target").merge(tank_dim_df.alias("source"),
        "target.TankKey = source.TankKey").whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
else:
    tank_dim_df.write.format("delta").saveAsTable(dim_tank_table)
# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/Gold/gold_incremental_check

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.window import Window

GOLD_DB = "gold_db"

def fact_garbage_log():
    table_name = "grb1_flatten"
    target_table = f"{GOLD_DB}.fact_garbage_log"
    df = spark.table("silver_db.grb1_flattened")
    
    if df.limit(1).count() == 0:
        return
    
    df = df.withColumnRenamed("id", "log_id").withColumns({
        "_gold_processed_at": current_timestamp(),
        "_gold_batch_id": lit(str(uuid.uuid4()))
    })

    dim_ship = spark.table(f"{GOLD_DB}.dim_ship").select("ShipKey", "shipId")
    dim_tank = spark.table(f"{GOLD_DB}.dim_tank").select("TankKey", "shipId", "TankId", "TankName")

    df = (df.join(dim_ship, "shipId", "left")
        .join(dim_tank, (df["shipId"] == dim_tank["shipId"]) & (df["activityData_sourceTank"] == dim_tank["TankId"]), "left")
        .withColumn("updated_at", col("_gold_processed_at")))
    activity = ["GrbPlaceNamePort","GrbQuantityInStorage","GrbStartPositionLongitude","GrbDate","SourceTankName","Remark(Food Waste)","Remark(Domestic wastes)","Remark(Operational wastes)"]

    id_cols = ["log_id", "activityId", "activityCode", "ShipKey", "TankKey", "_gold_processed_at", "updated_at","createdDateUTC", "azureReportingDate", "activityRecordBookID"]

    pivoted_df = (df.groupBy(*id_cols)
        .pivot("activityData_variableName", activity)
        .agg(first("activityData_variableValue"))
        .withColumnRenamed("Remark(Food Waste)", "Remark_FoodWaste")
        .withColumnRenamed("Remark(Domestic wastes)", "Remark_DomesticWastes")
        .withColumnRenamed("Remark(Operational wastes)", "Remark_OperationalWastes"))

    pivoted_df = pivoted_df.filter(col("activityCode").isin("A", "C", "E", "F", "G", "H"))
    
    window_spec = Window.partitionBy("log_id", "activityId").orderBy(col("_gold_processed_at").desc())
    pivoted_df = (pivoted_df.withColumn("row_num", row_number().over(window_spec))
        .filter(col("row_num") == 1)
        .drop("row_num"))
    
    if spark.catalog.tableExists(target_table):
        delta_table = DeltaTable.forName(spark, target_table)
        merge_condition = " AND ".join([f"t.{k}=s.{k}" for k in ["log_id", "activityId"]])
        (
            delta_table.alias("t")
            .merge(
                pivoted_df.alias("s"),
                merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        pivoted_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

    latest_ts = df.agg(max("_silver_processed_at")).first()[0]
    if latest_ts:
        update_gold_checkpoint(table_name, str(latest_ts))
    print(f"[{table_name}] upserted {pivoted_df.count()} rows")

fact_garbage_log()
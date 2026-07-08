# Databricks notebook source
# MAGIC %run /Workspace/Users/aparna.b.b@coditas.com/Stolt-Nielson/setup/config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import StructType, ArrayType
from pyspark.sql.window import Window
import uuid
from functools import reduce

# COMMAND ----------

BRONZE_DB = "bronze_db"
SILVER_DB = "silver_db"
source_system = config["source_system"]
TRACKER_TABLE = "tracker_table"
spark.sql(f"create database if not exists {SILVER_DB}")

# COMMAND ----------

def flatten_and_explode(df):
    while True:
        complex_cols = [(f.name, f.dataType)
            for f in df.schema.fields
            if isinstance(f.dataType, (StructType, ArrayType))]
        if not complex_cols:
            break
        name, dtype = complex_cols[0]
        if isinstance(dtype, StructType):
            df = df.select("*",*[col(f"{name}.{c.name}")
                    .alias(f"{name}_{c.name}")
                    for c in dtype.fields]).drop(name)
        else:
            df = df.withColumn(name,explode_outer(col(name)))
    return df

# COMMAND ----------

def transform_to_silver(df):
    w=Window.partitionBy("id").orderBy(desc("_ingested_at"))
    df=df.withColumn("rn",row_number().over(w)).filter(col("rn")==1).drop("rn")
    df=df.withColumn("entryDateTimeUtc",to_timestamp(col("entryDateTimeUtc"),"M/d/yyyy h:mm:ss a"))
    df=df.withColumn("createdDateUTC",to_timestamp(col("createdDateUTC"),"M/d/yyyy h:mm:ss a"))
    df=df.withColumn("azureReportingDate",to_timestamp(col("azureReportingDate"),"M/d/yyyy h:mm:ss a"))
    df=df.withColumn("shipName",upper(trim(col("shipName"))))
    return df

# COMMAND ----------

def inferSchema(df):
    candidates = ['timestamp','integer', 'double', 'boolean', 'string']
    tracker = []
    total_fails = []
    schema = df.schema
    columns = df.columns
    string_cols = [f.name for f in schema.fields if f.dataType.simpleString() == 'string']
    for c in string_cols:
        for t in candidates:
            condition = col(c).isNotNull() & expr(f"try_cast({c} as {t})").isNull()
            total_fails.append(sum(when(condition, 1).otherwise(0)).alias(f'{c}_{t}'))
    val = df.select(*total_fails).collect()[0].asDict() if total_fails else {}
    for c in columns:
        if c in string_cols:
            for t in candidates:
                key = f'{c}_{t}'
                if val.get(key, 1) == 0:
                    tracker.append(col(c).cast(t).alias(c))
                    break
            else:
                tracker.append(col(c))
        else:
            tracker.append(col(c))
    return df.select(*tracker)

# COMMAND ----------

def get_last_ts_checkpoint(source_system, table_name, level):
    row = spark.sql(f"""
        SELECT last_checkpoint FROM {TRACKER_TABLE}
        WHERE source_system = '{source_system}' AND table_name = '{table_name}' AND level = '{level}'
        ORDER BY processed_at DESC LIMIT 1""").first()
    return row["last_checkpoint"] if row else None

def update_ts_checkpoint(source_system, table_name, level, checkpoint):
    spark.sql(f"""
        INSERT INTO {TRACKER_TABLE} (source_system, table_name, level, last_checkpoint, processed_at)
        VALUES ('{source_system}', '{table_name}', '{level}', '{checkpoint}', current_timestamp())""")

# COMMAND ----------

def run_silver():
    for table_name in tables:
        source_table=f"{BRONZE_DB}.{table_name}"
        target_table=f"{SILVER_DB}.{table_name}_flattened"
        df=spark.table(source_table)
        last_time=get_last_ts_checkpoint(source_system,table_name,"silver")

        if last_time:
            df=df.filter(col("_ingested_at")>lit(last_time))
        if df.limit(1).count()==0:
            print("no new files")
            continue
        df=transform_to_silver(df)
        df=flatten_and_explode(df)
        df=inferSchema(df)
        required_cols = ['shipId','shipName','id','activityId']
        from functools import reduce as functools_reduce
        bad_condition = functools_reduce(lambda a, b: a | b,
            [col(c).isNull() for c in required_cols] + 
            [(col("activityId").isNotNull()) & (col("activityCode").isNull())]
        )
        bad_df = df.filter(bad_condition)
        if bad_df.limit(1).count() > 0:
            write_bad_records(bad_df, table_name)
            df = df.filter(~bad_condition)
            if df.limit(1).count() == 0:
                continue
        
        # Use withColumns to apply both columns at once
        df=df.withColumns({
            "_silver_processed_at": current_timestamp(),
            "_silver_batch_id": lit(str(uuid.uuid4()))
        })

        if not spark.catalog.tableExists(target_table):
            df.writeTo(target_table).using("delta").create()
        else:
            df.writeTo(target_table).append()

        latest_time=df.agg(max("_ingested_at")).first()[0]
        if latest_time:
            update_ts_checkpoint(source_system,table_name,"silver",str(latest_time))
        print(f"{table_name} completed")

# COMMAND ----------

def write_bad_records(df, table):
    if not df.head(1):
        return
    (   df.write.format("delta").mode("append")
        .saveAsTable(f"workspace.silver_db.bad_records_{table}"))
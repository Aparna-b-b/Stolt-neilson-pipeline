# Databricks notebook source
from pyspark.sql.functions import *
GOLD_DB = "gold_db"
start_date="2020-01-01"
end_date="2027-12-30"
date_df=(spark.sql(f"""
        SELECT explode(sequence(to_date('{start_date}'),
        to_date('{end_date}'),interval 1 day)) AS Date"""))

date_df = (date_df
    .withColumn("DateKey", date_format("Date", "yyyyMMdd").cast("int"))
    .withColumn("Day", dayofmonth("Date"))
    .withColumn("Month", month("Date"))
    .withColumn("MonthName", date_format("Date", "MMMM"))
    .withColumn("Quarter", quarter("Date"))
    .withColumn("Year", year("Date"))
    .withColumn("WeekOfYear", weekofyear("Date"))
    .withColumn("DayOfWeek", date_format("Date", "EEEE"))
)
date_df=date_df.select("DateKey","Date","Day","Month","MonthName","Quarter","Year","WeekOfYear","DayOfWeek")
date_df.write.mode("overwrite").format("delta").saveAsTable(f"{GOLD_DB}.dim_date")
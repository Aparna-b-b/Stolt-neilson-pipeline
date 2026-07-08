# Databricks notebook source
df_orb1=spark.table("bronze_db.orb1")
df_orb1.printSchema()

# COMMAND ----------

df_orb2=spark.table("bronze_db.orb2")
df_orb2.printSchema()

# COMMAND ----------

df_grb1=spark.table("bronze_db.grb1")
df_grb1.printSchema()

# COMMAND ----------

df_cargo= spark.table("bronze_db.cargo_log")
df_cargo.printSchema()

# COMMAND ----------

df_orb1.count()

# COMMAND ----------

df_orb2.count()

# COMMAND ----------

df_grb1.count()

# COMMAND ----------

df_cargo.count()

# COMMAND ----------

duplicates=spark.table("bronze_db.orb1").groupby("id").count().filter("count >1").select("id")
display(duplicates)

# COMMAND ----------

duplicates=spark.table("bronze_db.orb2").groupby("id").count().filter("count >1").select("id")
display(duplicates)

# COMMAND ----------

duplicates=spark.table("bronze_db.grb1").groupby("id").count().filter("count >1").select("id")
display(duplicates)

# COMMAND ----------

duplicates=spark.table("bronze_db.cargo_log").groupby("id").count().filter("count >1").select("id")
display(duplicates)

# COMMAND ----------

df_orb1.select("shipName").distinct().display()

# COMMAND ----------

df_orb2.select("shipName").distinct().display()

# COMMAND ----------

df_grb1.select("shipName").distinct().display()

# COMMAND ----------

df_cargo.select("shipName").distinct().display()

# COMMAND ----------

df_orb1.select("entryDateTimeUtc").distinct().display()

# COMMAND ----------

df_orb2.select("entryDateTimeUtc").distinct().display()

# COMMAND ----------

df_grb1.select("entryDateTimeUtc").distinct().display()

# COMMAND ----------

df_cargo.select("entryDateTimeUtc").distinct().display()

# COMMAND ----------

df_cargo.select("activityData").distinct().display()

# COMMAND ----------

df_orb1.select("azureReportingDate").distinct().display()

# COMMAND ----------



# COMMAND ----------

df_orb2.select("azureReportingDate").distinct().display()

# COMMAND ----------

df_cargo.select("azureReportingDate").distinct().display()

# COMMAND ----------

df_grb1.select("azureReportingDate").distinct().display()

# COMMAND ----------

df_orb1.select("activityName").distinct().display()

# COMMAND ----------

df_orb2.select("activityName").distinct().display()

# COMMAND ----------

df_grb1.select("activityName").distinct().display()

# COMMAND ----------

df_cargo.select("activityName").distinct().display()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   activityCode,
# MAGIC   activityName AS activity,
# MAGIC   activityData_variableName,
# MAGIC   sort_array(collect_set(activityData_variableValue)) AS activityData_variableValues
# MAGIC FROM workspace.silver_db.orb1_flattened
# MAGIC GROUP BY activityCode, activityName, activityData_variableName

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   activityCode,
# MAGIC   activityName AS activity,
# MAGIC   activityData_variableName,
# MAGIC   sort_array(collect_set(activityData_variableValue)) AS activityData_variableValues
# MAGIC FROM workspace.silver_db.orb2_flattened
# MAGIC GROUP BY activityCode, activityName, activityData_variableName

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   activityCode,
# MAGIC   activityName AS activity,
# MAGIC   activityData_variableName,
# MAGIC   sort_array(collect_set(activityData_variableValue)) AS activityData_variableValues
# MAGIC FROM workspace.silver_db.grb1_flattened
# MAGIC GROUP BY activityCode, activityName, activityData_variableName

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   activityCode,
# MAGIC   activityName AS activity,
# MAGIC   activityData_variableName,
# MAGIC   sort_array(collect_set(activityData_variableValue)) AS activityData_variableValues
# MAGIC FROM workspace.silver_db.cargo_log_flattened
# MAGIC GROUP BY activityCode, activityName, activityData_variableName
# MAGIC order by activityCode, activityName

# COMMAND ----------


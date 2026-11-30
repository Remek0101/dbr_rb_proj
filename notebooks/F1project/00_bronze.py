# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze Layer (incremental, append only)
# MAGIC Appends the landing folder `landing/files/<run_date>/` to bronze **once**.
# MAGIC A table that already has this `run_date` is skipped: the files are not read again,
# MAGIC and rows already in bronze are never changed.

# COMMAND ----------
from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils
from pyspark.sql.functions import col, explode

from dbr_rb_proj.helpers import (
    add_metadata,
    already_loaded,
    append_bronze,
    check_complete_load,
    resolve_run_date,
)

spark = DatabricksSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "dbx_rb_projects_non_prod")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("run_date", "")  # empty = Monday of the current week

CATALOG = dbutils.widgets.get("catalog")
BRONZE_LAYER = f"{CATALOG}.{dbutils.widgets.get('bronze_schema')}"
VOLUME_PATH = f"/Volumes/{CATALOG}/landing/files"
RUN_DATE = resolve_run_date(dbutils.widgets.get("run_date"))
print(f"run_date = {RUN_DATE}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Circuits

# COMMAND ----------
table = f"{BRONZE_LAYER}.circuits"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/circuits")
        .select("MRData.*")
        .withColumn("CircuitTable", explode(col("CircuitTable.Circuits")))
    )
    df = add_metadata(df, "circuits", RUN_DATE)
    check_complete_load(df, "circuits")
    append_bronze(df, table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Drivers

# COMMAND ----------
table = f"{BRONZE_LAYER}.drivers"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/drivers")
        .select("MRData.*")
        .withColumn("DriverTable", explode(col("DriverTable.Drivers")))
    )
    df = add_metadata(df, "drivers", RUN_DATE)
    check_complete_load(df, "drivers")
    append_bronze(df, table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Constructors

# COMMAND ----------
table = f"{BRONZE_LAYER}.constructors"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/constructors")
        .select("MRData.*")
        .withColumn("ConstructorTable", explode(col("ConstructorTable.Constructors")))
    )
    df = add_metadata(df, "constructors", RUN_DATE)
    check_complete_load(df, "constructors")
    append_bronze(df, table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Races

# COMMAND ----------
table = f"{BRONZE_LAYER}.races"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/races")
        .select("MRData.*")
        .withColumn("RaceTable", explode(col("RaceTable.Races")))
    )
    df = add_metadata(df, "races", RUN_DATE)
    check_complete_load(df, "races")
    append_bronze(df, table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Sprint

# COMMAND ----------
table = f"{BRONZE_LAYER}.sprint"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/sprint")
        .select("MRData.*")
        .withColumn("RaceTable", explode(col("RaceTable.Races")))
        .withColumn("SprintResult", explode(col("RaceTable.SprintResults")))
    )
    df = add_metadata(df, "sprint", RUN_DATE)
    check_complete_load(df, "sprint")
    append_bronze(df, table)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Results

# COMMAND ----------
table = f"{BRONZE_LAYER}.results"
if already_loaded(spark, table, RUN_DATE):
    print(f"{table}: {RUN_DATE} already loaded, skipped")
else:
    df = (
        spark.read.format("json").load(f"{VOLUME_PATH}/{RUN_DATE}/results")
        .select("MRData.*")
        .withColumn("RaceTable", explode(col("RaceTable.Races")))
        .withColumn("Result", explode(col("RaceTable.Results")))
    )
    df = add_metadata(df, "results", RUN_DATE)
    check_complete_load(df, "results")
    append_bronze(df, table)

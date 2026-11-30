# Databricks notebook source
# MAGIC %md
# MAGIC ## Log run
# MAGIC Runs after gold succeeded. Writes one row per table for this `run_date` into `utils.load_log`.
# MAGIC If an earlier task fails nothing is logged, so the next run picks the same date again.

# COMMAND ----------
from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils
from pyspark.sql.functions import col, current_timestamp

spark = DatabricksSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "dbx_rb_projects_non_prod")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("utils_schema", "utils")
dbutils.widgets.text("run_date", "")

CATALOG = dbutils.widgets.get("catalog")
BRONZE_LAYER = f"{CATALOG}.{dbutils.widgets.get('bronze_schema')}"
LOG_TABLE = f"{CATALOG}.{dbutils.widgets.get('utils_schema')}.load_log"
RUN_DATE = dbutils.widgets.get("run_date")
if not RUN_DATE:
    raise ValueError("run_date is required")

# COMMAND ----------
rows = []
for table in ["circuits", "constructors", "drivers", "races", "results", "sprint"]:
    full_name = f"{BRONZE_LAYER}.{table}"
    row_count = spark.table(full_name).where(col("_source_week") == RUN_DATE).count()
    rows.append((full_name, RUN_DATE, row_count))

log = spark.createDataFrame(rows, "table_name string, run_date string, row_count long")
log = log.withColumn("logged_at", current_timestamp())

# COMMAND ----------
# replace this run_date's rows, so running the same date again does not duplicate them
writer = log.write.format("delta")
if spark.catalog.tableExists(LOG_TABLE):
    writer = writer.mode("overwrite").option("replaceWhere", f"run_date = '{RUN_DATE}'")
writer.saveAsTable(LOG_TABLE)

log.show(truncate=False)

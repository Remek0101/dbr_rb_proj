# Databricks notebook source
# MAGIC %md
# MAGIC ## Next run date
# MAGIC Reads the load log (`utils.load_log`) and picks the first landing folder after the last logged run.
# MAGIC The date is handed to the next tasks as the task value `run_date`.

# COMMAND ----------
import re

from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils
from pyspark.sql.functions import max as max_

spark = DatabricksSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "dbx_rb_projects_non_prod")
dbutils.widgets.text("utils_schema", "utils")
dbutils.widgets.text("run_date_override", "")  # fill in to load one specific folder

CATALOG = dbutils.widgets.get("catalog")
LOG_TABLE = f"{CATALOG}.{dbutils.widgets.get('utils_schema')}.load_log"
VOLUME_PATH = f"/Volumes/{CATALOG}/landing/files"
OVERRIDE = dbutils.widgets.get("run_date_override")

# COMMAND ----------
# the landing folders, e.g. ["2026-05-12", "2026-05-18", ...]
names = [item.name.rstrip("/") for item in dbutils.fs.ls(VOLUME_PATH)]
folders = sorted(name for name in names if re.fullmatch(r"\d{4}-\d{2}-\d{2}", name))

# COMMAND ----------
# the last date that was loaded successfully; None (no log yet) means: start with the first folder
last_run_date = None
if spark.catalog.tableExists(LOG_TABLE):
    last_run_date = spark.table(LOG_TABLE).agg(max_("run_date")).first()[0]

# COMMAND ----------
newer = [folder for folder in folders if last_run_date is None or folder > last_run_date]

if OVERRIDE:
    run_date = OVERRIDE
elif newer:
    run_date = newer[0]  # the next folder, one per job run
else:
    run_date = last_run_date  # nothing new: bronze will skip it, nothing changes

print(f"last run: {last_run_date} | this run: {run_date} | folders still waiting after it: {newer[1:]}")
dbutils.jobs.taskValues.set(key="run_date", value=run_date)

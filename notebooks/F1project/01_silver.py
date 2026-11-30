# Databricks notebook source
# MAGIC %md
# MAGIC ## Silver Layer
# MAGIC Each table: **schema**, **read all of bronze**, **select** the columns, **apply** the types,
# MAGIC **deduplicate** on the keys, **overwrite**.
# MAGIC
# MAGIC Safe to rerun: silver is always rebuilt from whatever bronze holds.

# COMMAND ----------
from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils
from pyspark.sql import Window
from pyspark.sql.functions import coalesce, col, concat, lit, rank, row_number
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dbr_rb_proj.helpers import LINEAGE, apply_schema, write_silver

spark = DatabricksSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "dbx_rb_projects_non_prod")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("silver_schema", "silver")

CATALOG = dbutils.widgets.get("catalog")
BRONZE_LAYER = f"{CATALOG}.{dbutils.widgets.get('bronze_schema')}"
SILVER_LAYER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"

# COMMAND ----------
# MAGIC %md
# MAGIC ### Circuits

# COMMAND ----------
circuits_schema = StructType([
    StructField("circuit_id", StringType()),
    StructField("circuit_name", StringType()),
    StructField("locality", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("url", StringType()),
])
keys = ["circuit_id"]

bronze = spark.table(f"{BRONZE_LAYER}.circuits")
df = bronze.select(
    col("CircuitTable.circuitId").alias("circuit_id"),
    col("CircuitTable.circuitName").alias("circuit_name"),
    col("CircuitTable.Location.locality").alias("locality"),
    col("CircuitTable.Location.country").alias("country"),
    col("CircuitTable.Location.lat").alias("latitude"),
    col("CircuitTable.Location.long").alias("longitude"),
    col("CircuitTable.url").alias("url"),
    *LINEAGE,
)
df = apply_schema(df, circuits_schema)
# deduplicate: the newest row per circuit
window_ = Window.partitionBy(*keys).orderBy(col("_source_week").desc(), col("_processed_at").desc())
df = df.withColumn("row_number", row_number().over(window_)).where(col("row_number") == 1).drop("row_number")
write_silver(df, f"{SILVER_LAYER}.circuits", keys)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Constructors

# COMMAND ----------
constructors_schema = StructType([
    StructField("constructor_id", StringType()),
    StructField("constructor_name", StringType()),
    StructField("nationality", StringType()),
    StructField("url", StringType()),
])
keys = ["constructor_id"]

bronze = spark.table(f"{BRONZE_LAYER}.constructors")
df = bronze.select(
    col("ConstructorTable.constructorId").alias("constructor_id"),
    col("ConstructorTable.name").alias("constructor_name"),
    col("ConstructorTable.nationality").alias("nationality"),
    col("ConstructorTable.url").alias("url"),
    *LINEAGE,
)
df = apply_schema(df, constructors_schema)
# deduplicate: the newest row per constructor
window_ = Window.partitionBy(*keys).orderBy(col("_source_week").desc(), col("_processed_at").desc())
df = df.withColumn("row_number", row_number().over(window_)).where(col("row_number") == 1).drop("row_number")
write_silver(df, f"{SILVER_LAYER}.constructors", keys)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Drivers

# COMMAND ----------
drivers_schema = StructType([
    StructField("driver_id", StringType()),
    StructField("given_name", StringType()),
    StructField("family_name", StringType()),
    StructField("driver_code", StringType()),
    StructField("permanent_number", IntegerType()),
    StructField("date_of_birth", DateType()),
    StructField("nationality", StringType()),
    StructField("url", StringType()),
])
keys = ["driver_id"]

bronze = spark.table(f"{BRONZE_LAYER}.drivers")
df = bronze.select(
    col("DriverTable.driverId").alias("driver_id"),
    col("DriverTable.givenName").alias("given_name"),
    col("DriverTable.familyName").alias("family_name"),
    col("DriverTable.code").alias("driver_code"),
    col("DriverTable.permanentNumber").alias("permanent_number"),
    col("DriverTable.dateOfBirth").alias("date_of_birth"),
    col("DriverTable.nationality").alias("nationality"),
    col("DriverTable.url").alias("url"),
    *LINEAGE,
)
df = apply_schema(df, drivers_schema)
# deduplicate: the newest row per driver
window_ = Window.partitionBy(*keys).orderBy(col("_source_week").desc(), col("_processed_at").desc())
df = df.withColumn("row_number", row_number().over(window_)).where(col("row_number") == 1).drop("row_number")
write_silver(df, f"{SILVER_LAYER}.drivers", keys)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Races

# COMMAND ----------
races_schema = StructType([
    StructField("season", IntegerType()),
    StructField("round", IntegerType()),
    StructField("race_name", StringType()),
    StructField("circuit_id", StringType()),
    StructField("race_date", DateType()),
    StructField("race_start_utc", TimestampType()),
    StructField("qualifying_start_utc", TimestampType()),
    StructField("sprint_start_utc", TimestampType()),
    StructField("sprint_qualifying_start_utc", TimestampType()),
    StructField("url", StringType()),
])
keys = ["season", "round"]

bronze = spark.table(f"{BRONZE_LAYER}.races")
df = bronze.select(
    col("RaceTable.season").alias("season"),
    col("RaceTable.round").alias("round"),
    col("RaceTable.raceName").alias("race_name"),
    col("RaceTable.Circuit.circuitId").alias("circuit_id"),
    col("RaceTable.date").alias("race_date"),
    # date + "T" + time -> "2026-03-08T04:00:00Z"
    concat(col("RaceTable.date"), lit("T"), col("RaceTable.time")).alias("race_start_utc"),
    concat(col("RaceTable.Qualifying.date"), lit("T"), col("RaceTable.Qualifying.time")).alias("qualifying_start_utc"),
    concat(col("RaceTable.Sprint.date"), lit("T"), col("RaceTable.Sprint.time")).alias("sprint_start_utc"),
    # SprintShootout was renamed SprintQualifying: same session, so take whichever exists
    coalesce(
        concat(col("RaceTable.SprintQualifying.date"), lit("T"), col("RaceTable.SprintQualifying.time")),
        concat(col("RaceTable.SprintShootout.date"), lit("T"), col("RaceTable.SprintShootout.time")),
    ).alias("sprint_qualifying_start_utc"),
    col("RaceTable.url").alias("url"),
    *LINEAGE,
)
df = apply_schema(df, races_schema)
# deduplicate: the newest row per race
window_ = Window.partitionBy(*keys).orderBy(col("_source_week").desc(), col("_processed_at").desc())
df = df.withColumn("row_number", row_number().over(window_)).where(col("row_number") == 1).drop("row_number")
write_silver(df, f"{SILVER_LAYER}.races", keys)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Results

# COMMAND ----------
results_schema = StructType([
    StructField("season", IntegerType()),
    StructField("round", IntegerType()),
    StructField("driver_id", StringType()),
    StructField("finish_position", IntegerType()),
    StructField("position_text", StringType()),
    StructField("constructor_id", StringType()),
    StructField("car_number", IntegerType()),
    StructField("grid_position", IntegerType()),
    StructField("laps_completed", IntegerType()),
    StructField("points", DoubleType()),
    StructField("status", StringType()),
    StructField("race_time_millis", LongType()),
    StructField("race_time_text", StringType()),
    StructField("fastest_lap_number", IntegerType()),
    StructField("fastest_lap_rank", IntegerType()),
    StructField("fastest_lap_time", StringType()),
    StructField("fastest_lap_avg_speed", DoubleType()),
    StructField("fastest_lap_speed_units", StringType()),
])
# finish_position is part of the key: in the 1950s a driver could be classified twice (shared cars).
keys = ["season", "round", "driver_id", "finish_position"]

bronze = spark.table(f"{BRONZE_LAYER}.results")
df = bronze.select(
    col("RaceTable.season").alias("season"),
    col("RaceTable.round").alias("round"),
    col("Result.Driver.driverId").alias("driver_id"),
    col("Result.position").alias("finish_position"),
    col("Result.positionText").alias("position_text"),
    col("Result.Constructor.constructorId").alias("constructor_id"),
    col("Result.number").alias("car_number"),
    col("Result.grid").alias("grid_position"),
    col("Result.laps").alias("laps_completed"),
    col("Result.points").alias("points"),
    col("Result.status").alias("status"),
    col("Result.Time.millis").alias("race_time_millis"),
    col("Result.Time.time").alias("race_time_text"),
    col("Result.FastestLap.lap").alias("fastest_lap_number"),
    col("Result.FastestLap.rank").alias("fastest_lap_rank"),
    col("Result.FastestLap.Time.time").alias("fastest_lap_time"),
    col("Result.FastestLap.AverageSpeed.speed").alias("fastest_lap_avg_speed"),
    col("Result.FastestLap.AverageSpeed.units").alias("fastest_lap_speed_units"),
    *LINEAGE,
)
df = apply_schema(df, results_schema)
# deduplicate: for each driver in a race keep the rows of the newest week (a penalty changes the position)
window_ = Window.partitionBy("season", "round", "driver_id").orderBy(col("_source_week").desc())
df = df.withColumn("week_rank", rank().over(window_)).where(col("week_rank") == 1).drop("week_rank")
# rank keeps both rows of a 1950s driver who was classified twice; this removes only true repeats
df = df.dropDuplicates(keys)
write_silver(df, f"{SILVER_LAYER}.results", keys)

# COMMAND ----------
# MAGIC %md
# MAGIC ### Sprint results

# COMMAND ----------
sprint_schema = StructType([
    StructField("season", IntegerType()),
    StructField("round", IntegerType()),
    StructField("driver_id", StringType()),
    StructField("finish_position", IntegerType()),
    StructField("position_text", StringType()),
    StructField("constructor_id", StringType()),
    StructField("car_number", IntegerType()),
    StructField("grid_position", IntegerType()),
    StructField("laps_completed", IntegerType()),
    StructField("points", DoubleType()),
    StructField("status", StringType()),
    StructField("race_time_millis", LongType()),
    StructField("race_time_text", StringType()),
    StructField("fastest_lap_number", IntegerType()),
    StructField("fastest_lap_rank", IntegerType()),
    StructField("fastest_lap_time", StringType()),
])
keys = ["season", "round", "driver_id"]

bronze = spark.table(f"{BRONZE_LAYER}.sprint")
df = bronze.select(
    col("RaceTable.season").alias("season"),
    col("RaceTable.round").alias("round"),
    col("SprintResult.Driver.driverId").alias("driver_id"),
    col("SprintResult.position").alias("finish_position"),
    col("SprintResult.positionText").alias("position_text"),
    col("SprintResult.Constructor.constructorId").alias("constructor_id"),
    col("SprintResult.number").alias("car_number"),
    col("SprintResult.grid").alias("grid_position"),
    col("SprintResult.laps").alias("laps_completed"),
    col("SprintResult.points").alias("points"),
    col("SprintResult.status").alias("status"),
    col("SprintResult.Time.millis").alias("race_time_millis"),
    col("SprintResult.Time.time").alias("race_time_text"),
    col("SprintResult.FastestLap.lap").alias("fastest_lap_number"),
    col("SprintResult.FastestLap.rank").alias("fastest_lap_rank"),
    col("SprintResult.FastestLap.Time.time").alias("fastest_lap_time"),
    *LINEAGE,
)
df = apply_schema(df, sprint_schema)
# deduplicate: the newest row per driver in a race
window_ = Window.partitionBy(*keys).orderBy(col("_source_week").desc(), col("_processed_at").desc())
df = df.withColumn("row_number", row_number().over(window_)).where(col("row_number") == 1).drop("row_number")
write_silver(df, f"{SILVER_LAYER}.sprint_results", keys)

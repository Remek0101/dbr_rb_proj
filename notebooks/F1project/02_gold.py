# Databricks notebook source
# MAGIC %md
# MAGIC ## Gold Layer
# MAGIC Rebuilt completely from silver, so safe to rerun. Design: `docs/silver_gold_design.md`.

# COMMAND ----------
from databricks.connect import DatabricksSession
from databricks.sdk.runtime import dbutils
from pyspark.sql import Window
from pyspark.sql import functions as F

from dbr_rb_proj.helpers import write_gold

spark = DatabricksSession.builder.getOrCreate()

# COMMAND ----------
dbutils.widgets.text("catalog", "dbx_rb_projects_non_prod")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.text("gold_schema", "gold")

CATALOG = dbutils.widgets.get("catalog")
SILVER_LAYER = f"{CATALOG}.{dbutils.widgets.get('silver_schema')}"
GOLD_LAYER = f"{CATALOG}.{dbutils.widgets.get('gold_schema')}"

# COMMAND ----------
# MAGIC %md
# MAGIC ### Dimensions

# COMMAND ----------
dim_circuit = spark.table(f"{SILVER_LAYER}.circuits").select(
    "circuit_id", "circuit_name", "locality", "country", "latitude", "longitude", "url"
)
write_gold(dim_circuit, f"{GOLD_LAYER}.dim_circuit")

dim_constructor = spark.table(f"{SILVER_LAYER}.constructors").select(
    "constructor_id", "constructor_name", "nationality", "url"
)
write_gold(dim_constructor, f"{GOLD_LAYER}.dim_constructor")

dim_driver = spark.table(f"{SILVER_LAYER}.drivers").select(
    "driver_id",
    F.concat_ws(" ", "given_name", "family_name").alias("driver_name"),
    "given_name",
    "family_name",
    "driver_code",
    "permanent_number",
    "date_of_birth",
    "nationality",
    "url",
)
write_gold(dim_driver, f"{GOLD_LAYER}.dim_driver")

dim_race = spark.table(f"{SILVER_LAYER}.races").select(
    "season",
    "round",
    "race_name",
    "circuit_id",
    "race_date",
    "race_start_utc",
    F.col("sprint_start_utc").isNotNull().alias("has_sprint"),
    "url",
)
write_gold(dim_race, f"{GOLD_LAYER}.dim_race")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Fact: race and sprint results

# COMMAND ----------
fact_columns = [
    "season",
    "round",
    "driver_id",
    "constructor_id",
    "finish_position",
    "position_text",
    "grid_position",
    "laps_completed",
    "points",
    "status",
    "race_time_millis",
    "fastest_lap_rank",
    "fastest_lap_time",
]
race_sessions = spark.table(f"{SILVER_LAYER}.results").select(F.lit("RACE").alias("session_type"), *fact_columns)
sprint_sessions = spark.table(f"{SILVER_LAYER}.sprint_results").select(
    F.lit("SPRINT").alias("session_type"), *fact_columns
)

# position_text is numeric only for classified drivers ('R', 'D', ... otherwise).
classified = F.col("position_text").rlike("^[0-9]+$")
fact_race_results = (
    race_sessions.unionByName(sprint_sessions)
    .withColumn("is_classified", classified)
    .withColumn("is_win", classified & (F.col("finish_position") == 1))
    .withColumn("is_podium", classified & (F.col("finish_position") <= 3))
    # grid 0 means a pit lane start, so no meaningful gain can be computed
    .withColumn(
        "positions_gained",
        F.when(F.col("grid_position") > 0, F.col("grid_position") - F.col("finish_position")),
    )
)
write_gold(fact_race_results, f"{GOLD_LAYER}.fact_race_results")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Season standings

# COMMAND ----------
def season_standings(fact, entity):
    """Computed standings per season for entity ('driver_id' or 'constructor_id')."""
    is_race = F.col("session_type") == "RACE"

    # countDistinct over rounds: a shared-car driver has two rows for one race.
    totals = fact.groupBy("season", entity).agg(
        F.round(F.sum("points"), 2).alias("points"),  # race and sprint points
        F.countDistinct(F.when(is_race & F.col("is_win"), F.col("round"))).alias("wins"),
        F.countDistinct(F.when(is_race & F.col("is_podium"), F.col("round"))).alias("podium_rounds"),
        F.countDistinct(F.when(is_race, F.col("round"))).alias("races_entered"),
        F.max("round").alias("last_round_included"),
    )

    # most points first, then most wins
    by_points = Window.partitionBy("season").orderBy(F.col("points").desc(), F.col("wins").desc())
    return totals.withColumn("computed_rank", F.rank().over(by_points))


fact = spark.table(f"{GOLD_LAYER}.fact_race_results")
write_gold(season_standings(fact, "driver_id"), f"{GOLD_LAYER}.driver_standings")
write_gold(season_standings(fact, "constructor_id"), f"{GOLD_LAYER}.constructor_standings")

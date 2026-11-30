"""Reusable helpers for the pipeline."""

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

# Technical columns added by bronze: where a row came from.
LINEAGE = ["_source_week", "_processed_at", "_source_file"]


# ===========================================================================
# bronze
# ===========================================================================
def add_metadata(df: DataFrame, entity: str, run_date: str) -> DataFrame:
    """Add ingestion metadata columns to a DataFrame read directly from files.

    Columns added:
      _entity       literal entity name, e.g. "races"
      _processed_at timestamp of when the data was processed
      _source_file  full path of the source file in the volume
      _source_week  week folder date (yyyy-MM-dd) from landing/<week>/<file>, as a date

    """
    source_file = F.col("_metadata.file_path")
    return (
        df.withColumn("_entity", F.lit(entity))
        .withColumn("_processed_at", F.current_timestamp())
        .withColumn("_source_file", source_file)
        .withColumn("_source_week", F.lit(run_date))
    )


def already_loaded(spark: SparkSession, table: str, run_date: str) -> bool:
    """True if the bronze table already holds this landing folder, so it must not be read again."""
    if not spark.catalog.tableExists(table):
        return False
    return not spark.table(table).where(F.col("_source_week") == run_date).isEmpty()


def append_bronze(df: DataFrame, table: str) -> None:
    """Add new rows to a bronze table (catalog.schema.table). Existing rows are never changed."""
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)


# ===========================================================================
# run date and load check (bronze)
# ===========================================================================
def resolve_run_date(value: str = "") -> str:
    """Return the given date (yyyy-MM-dd). If empty, return the Monday of the current week."""
    if value:
        date.fromisoformat(value)  # fails on a badly typed date
        return value
    today = date.today()
    monday = today - timedelta(days=today.weekday())
    return monday.isoformat()


def check_complete_load(bronze: DataFrame, name: str) -> None:
    """Stop if the week has fewer rows than the API said it would (a missing page).

    Important before a season snapshot write, which deletes rows that are not in the load.
    """
    expected = bronze.agg(F.max(F.col("total").cast("int"))).first()[0]
    loaded = bronze.count()
    if expected is not None and loaded < expected:
        raise ValueError(f"Incomplete bronze load for {name}: {loaded} of {expected} rows.")


# ===========================================================================
# silver: clean
# ===========================================================================
def apply_schema(df: DataFrame, schema: StructType) -> DataFrame:
    """Convert the columns named in the schema to their types. Other columns are left as they are.

    Empty text, and text that cannot be converted to the type, becomes NULL.
    """
    for field in schema.fields:
        data_type = field.dataType.simpleString()  # e.g. IntegerType() -> "int"
        df = df.withColumn(field.name, F.expr(f"try_cast(nullif(trim(`{field.name}`), '') AS {data_type})"))
    return df


# ===========================================================================
# silver: write
# ===========================================================================
def write_silver(df: DataFrame, target: str, keys: list[str]) -> None:
    """Rebuild a silver table from the deduplicated data, so a rerun gives the same table."""
    for key in keys:
        missing = df.where(F.col(key).isNull()).count()
        if missing > 0:
            raise ValueError(f"{target}: {missing} rows have no value in key column {key}")

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"loaded {target}")


# ===========================================================================
# gold
# ===========================================================================
def write_gold(df: DataFrame, table: str) -> None:
    """Rebuild a gold table completely, so a rerun gives the same table."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    print(f"loaded {table}")

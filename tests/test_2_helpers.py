"""Tests for the helper functions. These need Spark, so they ask for the `spark` fixture.

The pattern: build a tiny DataFrame, call the function, check the rows.
"""

from datetime import date

import pytest
from pyspark.sql.types import DateType, IntegerType, StructField, StructType

from dbr_rb_proj.helpers import add_metadata, already_loaded, apply_schema, check_complete_load, write_silver


# ---------------------------------------------------------------- apply_schema
def test_apply_schema_converts_text_to_the_right_types(spark):
    # GIVEN: everything is text, as in bronze
    df = spark.createDataFrame([("23", "1996-03-23")], "number string, born string")
    schema = StructType([StructField("number", IntegerType()), StructField("born", DateType())])

    # WHEN
    row = apply_schema(df, schema).first()

    # THEN
    assert row["number"] == 23
    assert row["born"] == date(1996, 3, 23)


def test_apply_schema_turns_bad_values_into_null(spark):
    df = spark.createDataFrame([("None",), ("",)], "number string")
    schema = StructType([StructField("number", IntegerType())])

    rows = apply_schema(df, schema).collect()

    assert rows[0]["number"] is None
    assert rows[1]["number"] is None


# ---------------------------------------------------------------- bronze helpers
def test_add_metadata_records_where_a_row_came_from(spark, tmp_path):
    # `tmp_path` is a pytest fixture: an empty temporary folder
    if type(spark).__module__.startswith("pyspark.sql.connect"):
        pytest.skip("a file on this computer cannot be read from a remote cluster")
    file = tmp_path / "page_1.json"
    file.write_text('{"id": "a"}', encoding="utf-8")
    df = spark.read.json(file.as_uri())

    row = add_metadata(df, "drivers", "2026-05-12").first()

    assert row["_entity"] == "drivers"
    assert row["_source_week"] == "2026-05-12"
    assert row["_source_file"].endswith("page_1.json")


def test_already_loaded_knows_which_weeks_are_in_the_table(spark):
    # GIVEN: a temporary table holding one week
    df = spark.createDataFrame([("2026-05-12",)], "_source_week string")
    df.createOrReplaceTempView("my_bronze")

    assert already_loaded(spark, "my_bronze", "2026-05-12") is True
    assert already_loaded(spark, "my_bronze", "2026-05-18") is False


def test_complete_load_passes(spark):
    # the API said there are 2 rows ("total") and we have 2
    df = spark.createDataFrame([("2",), ("2",)], "total string")

    check_complete_load(df, "drivers")  # no error means the test passes


def test_incomplete_load_raises_an_error(spark):
    # the API said 3 rows, we only have 2
    df = spark.createDataFrame([("3",), ("3",)], "total string")

    # `pytest.raises` means: this block MUST fail with this error
    with pytest.raises(ValueError):
        check_complete_load(df, "drivers")


# ---------------------------------------------------------------- silver write
def test_silver_refuses_a_row_without_a_key(spark):
    df = spark.createDataFrame([("albon",), (None,)], "driver_id string")

    with pytest.raises(ValueError):
        write_silver(df, "silver.drivers", ["driver_id"])

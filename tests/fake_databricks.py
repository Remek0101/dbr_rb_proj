"""Lets a Databricks notebook run on your computer.

A notebook expects real tables and `dbutils`. Here they are replaced with simple stand-ins:

  spark.table("...")        returns the made-up DataFrame you gave the test
  write_silver / write_gold keep the result in memory instead of writing a table
  dbutils                   a small fake with widgets, folder listing and task values

You can use it without understanding the details. In a test:

    notebook.tables["bronze.drivers"] = my_dataframe    # 1. input
    notebook.run("01_silver.py")                        # 2. run
    result = notebook.tables["silver.drivers"]          # 3. output
"""

import pathlib
import runpy
import sys
import types

NOTEBOOKS = pathlib.Path(__file__).parent.parent / "notebooks" / "F1project"


def short_name(table: str) -> str:
    """'my_catalog.silver.drivers' -> 'silver.drivers', so tests do not care about the catalog."""
    return ".".join(table.split(".")[-2:])


class FakeSpark:
    """Behaves like the real Spark session, except that tables come from a dictionary."""

    def __init__(self, real_spark, tables):
        self.real_spark = real_spark
        self.tables = tables
        self.catalog = types.SimpleNamespace(tableExists=lambda name: short_name(name) in tables)

    def table(self, name):
        return self.tables[short_name(name)]

    def __getattr__(self, name):  # anything else goes to the real Spark
        return getattr(self.real_spark, name)


class FakeWidgets:
    def __init__(self, values):
        self.values = values

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class FakeFileSystem:
    def __init__(self, folders):
        self.folders = folders

    def ls(self, path):
        return [types.SimpleNamespace(name=f"{folder}/") for folder in self.folders]


class FakeTaskValues:
    def __init__(self):
        self.values = {}

    def set(self, key, value):
        self.values[key] = value


class NotebookRunner:
    def __init__(self, spark, monkeypatch):
        self.spark = spark
        self.monkeypatch = monkeypatch  # pytest tool: replaces things and undoes it after the test
        self.tables = {}  # "schema.table" -> DataFrame, both input and output
        self.widgets = {}  # widget name -> value
        self.folders = []  # folder names dbutils.fs.ls returns
        self.task_values = FakeTaskValues()

    def run(self, notebook_file: str):
        dbutils = types.SimpleNamespace(
            widgets=FakeWidgets(self.widgets),
            fs=FakeFileSystem(self.folders),
            jobs=types.SimpleNamespace(taskValues=self.task_values),
        )

        # The two Databricks imports at the top of every notebook get our fakes.
        connect = types.ModuleType("databricks.connect")
        fake_spark = FakeSpark(self.spark, self.tables)
        connect.DatabricksSession = types.SimpleNamespace(
            builder=types.SimpleNamespace(getOrCreate=lambda: fake_spark)
        )
        runtime = types.ModuleType("databricks.sdk.runtime")
        runtime.dbutils = dbutils
        for parent in ("databricks", "databricks.sdk"):
            if parent not in sys.modules:
                self.monkeypatch.setitem(sys.modules, parent, types.ModuleType(parent))
        self.monkeypatch.setitem(sys.modules, "databricks.connect", connect)
        self.monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", runtime)

        # Writing a table now just remembers the DataFrame.
        from dbr_rb_proj import helpers

        def remember(df, table, *args):
            self.tables[short_name(table)] = df

        self.monkeypatch.setattr(helpers, "write_silver", remember)
        self.monkeypatch.setattr(helpers, "write_gold", remember)

        runpy.run_path(str(NOTEBOOKS / notebook_file))

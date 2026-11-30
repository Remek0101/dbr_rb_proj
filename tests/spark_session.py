"""Creates the Spark session for the tests. You normally do not need to change this file.

  * only plain pyspark installed (.venv-local)  -> local Spark, no cluster needed
  * databricks-connect installed (.venv)        -> Databricks
Force one with the environment variable SPARK_MODE=local or SPARK_MODE=databricks.
"""

import importlib.util
import os
import pathlib
import sys
import tempfile


def has_databricks_connect() -> bool:
    try:
        return importlib.util.find_spec("databricks.connect") is not None
    except ModuleNotFoundError:  # no "databricks" package at all
        return False


def spark_mode() -> str:
    mode = os.environ.get("SPARK_MODE", "").lower()
    if mode in ("local", "databricks"):
        return mode
    return "databricks" if has_databricks_connect() else "local"


def create_spark():
    return create_local_spark() if spark_mode() == "local" else create_databricks_spark()


def create_local_spark():
    if has_databricks_connect():
        raise RuntimeError("Local Spark needs the environment without databricks-connect (.venv-local).")
    from pyspark.sql import SparkSession

    # Spark must use the same Python as the tests.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if os.name == "nt":  # Windows
        # Without this, Java 17 can fail with "Unable to establish loopback connection".
        socket_dir = pathlib.Path(os.environ.get("PUBLIC", r"C:\Users\Public")) / "spark_tmp"
        socket_dir.mkdir(parents=True, exist_ok=True)
        os.environ["JAVA_TOOL_OPTIONS"] = f"-Djdk.net.unixdomain.tmpdir={socket_dir.as_posix()}"

    # Creating the warehouse folder up front avoids needing winutils.exe on Windows.
    warehouse = pathlib.Path(tempfile.mkdtemp(prefix="spark-warehouse-"))

    return (
        SparkSession.builder.master("local[2]")  # run on this computer, using 2 cores
        .appName("tests")
        .config("spark.sql.warehouse.dir", warehouse.as_uri())
        .config("spark.sql.shuffle.partitions", "1")  # faster for tiny data
        .config("spark.sql.session.timeZone", "UTC")  # same as Databricks
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def create_databricks_spark():
    from databricks.connect import DatabricksSession
    from databricks.sdk import WorkspaceClient

    config = WorkspaceClient().config
    if not (config.serverless_compute_id or config.cluster_id or os.environ.get("SPARK_REMOTE")):
        os.environ["DATABRICKS_SERVERLESS_COMPUTE_ID"] = "auto"  # no cluster set: use serverless
    return DatabricksSession.builder.getOrCreate()

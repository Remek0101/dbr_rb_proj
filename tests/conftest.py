"""pytest reads this file automatically. It defines the "fixtures" every test can use.

A fixture is something a test asks for by naming it as an argument:

    def test_something(spark):      <- pytest sees "spark" and passes in a Spark session
"""

import pytest
from fake_databricks import NotebookRunner
from spark_session import create_spark, spark_mode


def pytest_report_header(config):
    return f"spark mode: {spark_mode()}"


@pytest.fixture(scope="session")  # "session" = created once and shared by all tests
def spark():
    return create_spark()


@pytest.fixture()
def notebook(spark, monkeypatch):
    """Runs a real notebook with made-up data. See fake_databricks.py."""
    return NotebookRunner(spark, monkeypatch)

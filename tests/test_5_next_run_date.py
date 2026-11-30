"""Tests for 90_next_run_date.py: which landing folder does the job load next?"""

FOLDERS = ["2026-05-12", "2026-05-18", "2026-06-01"]


def next_run_date(spark, notebook, already_logged, override=""):
    """Run the notebook and return the date it chose."""
    notebook.folders.extend(FOLDERS)
    notebook.widgets["run_date_override"] = override
    if already_logged:
        rows = [(day,) for day in already_logged]
        notebook.tables["utils.load_log"] = spark.createDataFrame(rows, "run_date string")

    notebook.run("90_next_run_date.py")

    return notebook.task_values.values["run_date"]


def test_without_a_log_it_starts_with_the_first_folder(spark, notebook):
    assert next_run_date(spark, notebook, already_logged=[]) == "2026-05-12"


def test_it_takes_the_folder_after_the_last_logged_one(spark, notebook):
    assert next_run_date(spark, notebook, already_logged=["2026-05-12"]) == "2026-05-18"


def test_with_nothing_new_it_repeats_the_last_folder(spark, notebook):
    assert next_run_date(spark, notebook, already_logged=["2026-06-01"]) == "2026-06-01"


def test_override_wins_over_the_log(spark, notebook):
    chosen = next_run_date(spark, notebook, already_logged=["2026-06-01"], override="2026-05-12")

    assert chosen == "2026-05-12"

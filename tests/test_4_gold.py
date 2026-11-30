"""Tests for the gold notebook (02_gold.py): give it silver rows, check the gold tables."""

# What the silver tables look like
RESULTS = (
    "season int, round int, driver_id string, constructor_id string, finish_position int, position_text string, "
    "grid_position int, laps_completed int, points double, status string, race_time_millis long, "
    "fastest_lap_rank int, fastest_lap_time string"
)
SILVER_SCHEMAS = {
    "circuits": "circuit_id string, circuit_name string, locality string, country string, latitude double, "
    "longitude double, url string",
    "constructors": "constructor_id string, constructor_name string, nationality string, url string",
    "drivers": "driver_id string, given_name string, family_name string, driver_code string, "
    "permanent_number int, date_of_birth date, nationality string, url string",
    "races": "season int, round int, race_name string, circuit_id string, race_date date, "
    "race_start_utc timestamp, sprint_start_utc timestamp, url string",
    "results": RESULTS,
    "sprint_results": RESULTS,
}


def run_gold(spark, notebook, **silver_rows):
    """Run the gold notebook. Tables you do not give are empty."""
    for table, schema in SILVER_SCHEMAS.items():
        notebook.tables[f"silver.{table}"] = spark.createDataFrame(silver_rows.get(table, []), schema)
    notebook.run("02_gold.py")


def result(round_number, driver_id, position, points):
    """One result row; only the values the tests care about are arguments."""
    return (2026, round_number, driver_id, "team", position, str(position), 1, 50, points, "Finished",
            None, None, None)


def test_driver_name_is_first_and_last_name(spark, notebook):
    drivers = [("ann", "Ann", "Smith", None, None, None, None, None)]

    run_gold(spark, notebook, drivers=drivers)

    row = notebook.tables["gold.dim_driver"].first()
    assert row["driver_name"] == "Ann Smith"


def test_first_place_is_marked_as_a_win(spark, notebook):
    results = [result(1, "ann", 1, 25.0), result(1, "bob", 2, 18.0)]

    run_gold(spark, notebook, results=results)

    wins = notebook.tables["gold.fact_race_results"].where("is_win").collect()
    assert [row["driver_id"] for row in wins] == ["ann"]


def test_standings_add_race_and_sprint_points(spark, notebook):
    # GIVEN: bob wins the race, ann wins the sprint
    results = [result(1, "ann", 2, 18.0), result(1, "bob", 1, 25.0)]
    sprint = [result(1, "ann", 1, 8.0)]

    # WHEN
    run_gold(spark, notebook, results=results, sprint_results=sprint)

    # THEN: ann 18 + 8 = 26 is ahead of bob 25
    standings = {row["driver_id"]: row for row in notebook.tables["gold.driver_standings"].collect()}
    assert standings["ann"]["points"] == 26.0
    assert standings["ann"]["computed_rank"] == 1
    assert standings["bob"]["computed_rank"] == 2

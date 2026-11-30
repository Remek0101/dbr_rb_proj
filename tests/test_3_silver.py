"""Tests for the silver notebook (01_silver.py).

Each test gives the notebook a few bronze rows, runs it, and checks one silver table.
You only fill in the table you care about; the other bronze tables are left empty.
"""

# ------------------------------------------------------------------------------------------------
# What the bronze tables look like. Copy this once, you do not need to read it for the tests.
# ------------------------------------------------------------------------------------------------
LINEAGE = "_source_week string, _processed_at string, _source_file string"
LOCATION = "struct<country:string,lat:string,locality:string,long:string>"
CIRCUIT = f"struct<Location:{LOCATION},circuitId:string,circuitName:string,url:string>"
SESSION = "struct<date:string,time:string>"
RESULT = (
    "struct<Driver:struct<driverId:string>,Constructor:struct<constructorId:string>,position:string,"
    "positionText:string,number:string,grid:string,laps:string,points:string,status:string,"
    "Time:struct<millis:string,time:string>,"
    "FastestLap:struct<lap:string,rank:string,Time:struct<time:string>,"
    "AverageSpeed:struct<speed:string,units:string>>>"
)
BRONZE_SCHEMAS = {
    "circuits": f"CircuitTable {CIRCUIT}",
    "constructors": "ConstructorTable struct<constructorId:string,name:string,nationality:string,url:string>",
    "drivers": (
        "DriverTable struct<code:string,dateOfBirth:string,driverId:string,familyName:string,givenName:string,"
        "nationality:string,permanentNumber:string,url:string>"
    ),
    "races": (
        f"RaceTable struct<season:string,round:string,raceName:string,Circuit:{CIRCUIT},date:string,time:string,"
        f"Qualifying:{SESSION},Sprint:{SESSION},SprintQualifying:{SESSION},SprintShootout:{SESSION},url:string>"
    ),
    "results": f"RaceTable struct<season:string,round:string>, Result {RESULT}",
    "sprint": f"RaceTable struct<season:string,round:string>, SprintResult {RESULT}",
}


# ------------------------------------------------------------------------------------------------
# Small helpers so the tests stay short
# ------------------------------------------------------------------------------------------------
def run_silver(spark, notebook, **bronze_rows):
    """Run the silver notebook. Example: run_silver(spark, notebook, drivers=[row, row])"""
    for table, schema in BRONZE_SCHEMAS.items():
        rows = bronze_rows.get(table, [])
        notebook.tables[f"bronze.{table}"] = spark.createDataFrame(rows, f"{schema}, {LINEAGE}")
    notebook.run("01_silver.py")


def bronze_row(week, *columns):
    """One bronze row: the data columns plus the three lineage columns."""
    return (*columns, week, "2026-01-01 00:00:00", "page_1.json")


def driver(driver_id, number):
    return {"driverId": driver_id, "permanentNumber": number}


def result(driver_id, position):
    return {"Driver": {"driverId": driver_id}, "position": position}


def race(season, round_number):
    return {"season": season, "round": round_number}


# ------------------------------------------------------------------------------------------------
# The tests
# ------------------------------------------------------------------------------------------------
def test_same_driver_in_two_weeks_gives_one_row_with_the_newest_data(spark, notebook):
    # GIVEN: albon's number changed between the two loads
    rows = [
        bronze_row("2026-05-12", driver("albon", "23")),
        bronze_row("2026-05-18", driver("albon", "45")),
    ]

    # WHEN
    run_silver(spark, notebook, drivers=rows)

    # THEN
    silver = notebook.tables["silver.drivers"].collect()
    assert len(silver) == 1
    assert silver[0]["permanent_number"] == 45


def test_driver_missing_from_a_newer_week_is_kept(spark, notebook):
    rows = [
        bronze_row("2026-05-12", driver("old_driver", "1")),
        bronze_row("2026-05-18", driver("albon", "23")),
    ]

    run_silver(spark, notebook, drivers=rows)

    names = [row["driver_id"] for row in notebook.tables["silver.drivers"].collect()]
    assert sorted(names) == ["albon", "old_driver"]


def test_a_penalty_replaces_the_old_position(spark, notebook):
    # GIVEN: 2nd in the first load, 5th after a penalty
    rows = [
        bronze_row("2026-05-12", race("2026", "1"), result("albon", "2")),
        bronze_row("2026-05-18", race("2026", "1"), result("albon", "5")),
    ]

    run_silver(spark, notebook, results=rows)

    silver = notebook.tables["silver.results"].collect()
    assert len(silver) == 1
    assert silver[0]["finish_position"] == 5


def test_a_driver_classified_twice_in_one_race_keeps_both_rows(spark, notebook):
    # In the 1950s drivers could share a car, so one driver can appear twice
    rows = [
        bronze_row("2026-05-12", race("1955", "1"), result("fangio", "2")),
        bronze_row("2026-05-12", race("1955", "1"), result("fangio", "3")),
    ]

    run_silver(spark, notebook, results=rows)

    positions = [row["finish_position"] for row in notebook.tables["silver.results"].collect()]
    assert sorted(positions) == [2, 3]

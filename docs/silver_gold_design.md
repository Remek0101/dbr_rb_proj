# F1 silver and gold design

## Flow

`landing` (weekly JSON) → `bronze` (append only, one set of rows per `_source_week`) → `silver` (current state,
no duplicates) → `gold` (star schema).

Code: reusable functions are in `src/dbr_rb_proj/helpers.py`. Each silver table has a schema (a `StructType` with names and types) and selects its columns by hand and keys defined in `01_silver.py`, followed by the same steps: read bronze, `select`, `apply_schema`, deduplication on the keys, `write_silver`.
Job: `resources/job_f1.yml` (see Job below).

## Bronze: incremental, append only

`00_bronze.py` appends the landing folder named `run_date` once per table. If the table already has that
`_source_week`, the files are not read again. Existing rows are never changed or replaced. A folder with
fewer rows than the API `total` is not appended, so it can be fixed and run again.

To reload a corrected folder, first delete its rows from the bronze table (`_source_week = '<date>'`).

A folder is identified by its date, not by what it contains: any folder may hold only the current season or
all of history. Silver handles both, replacing exactly the seasons present in the load.

## Silver load pattern

Bronze is incremental; silver is not. Every run reads **all** of bronze, deduplicates and overwrites the silver
table. The data is small (tens of thousands of rows), so this is cheap and needs no `run_date`.

Deduplication is written out in `01_silver.py`: the newest `_source_week` per business key.

For `results` all rows of the newest week are kept per `season, round, driver_id`, then exact repeats of the key
(including `finish_position`) are dropped, so 1950s drivers classified twice survive.

Limit: a row whose key disappears from newer loads stays. For example, if the calendar shrinks and rounds are
renumbered, the old last round remains in `races`.

If data grows large, change silver to process only new bronze rows.

## Silver tables

| Table | Grain / business key |
|---|---|
| `circuits` | `circuit_id` |
| `constructors` | `constructor_id` |
| `drivers` | `driver_id` |
| `races` | `season, round` |
| `results` | `season, round, driver_id, finish_position` (1950s shared cars give a driver two rows in a race) |
| `sprint_results` | `season, round, driver_id` |

All are flattened and typed, and keep `_source_week`, `_processed_at`, `_source_file`.

## Type conversion

Values are trimmed. Empty text and values that do not convert to the declared type become NULL without an
error (for example car number "None" in 1961-1963). A selected bronze field that is missing stops the run; a new
bronze field is ignored. `race_start_utc` and the other start times are NULL when the source has no time.

## Idempotency and safety

- A rerun produces the same tables, whatever order the weeks were loaded into bronze.
- Bronze does not append a folder with fewer rows than the API `total`.
- A NULL business key stops the run before that table is written.
- The job has `max_concurrent_runs: 1`.
- Silver and gold tables are overwritten one at a time. If a run fails half way, rerun it.

## Gold tables

| Table | Grain |
|---|---|
| `dim_circuit`, `dim_constructor`, `dim_driver` | one per natural key |
| `dim_race` | `season, round` |
| `fact_race_results` | `season, round, session_type (RACE/SPRINT), driver_id, finish_position` |
| `driver_standings` | `season, driver_id` |
| `constructor_standings` | `season, constructor_id` |

Natural keys are used instead of surrogate keys; they are stable in the source.

Standings are **computed** by summing race and sprint points. They are not official: older seasons counted
only a driver's best results, the constructors' championship began in 1958, disqualifications from a
championship are not in the data, and ties are broken by points then wins only. Constructor rows exist for
every season, including 1950-1957.

## Adding schema fields

Add the column to the schema and the `select`; the next run rebuilds the table with it.

## Job

`resources/job_f1.yml` defines `f1_medallion`: next_run_date -> bronze -> silver -> gold -> log_run.

| Parameter | Default | Meaning |
|---|---|---|
| `catalog` | bundle variable `catalog` of the target | catalog read and written |
| `run_date_override` | empty | load this landing folder instead of the next one |

`next_run_date` picks the first landing folder after the newest `run_date` in `utils.load_log` and passes it to
bronze as a task value. With an empty log it starts with the first landing folder. One folder is
loaded per run. `log_run` writes one row per bronze table (`table_name, run_date, row_count, logged_at`) only
after gold succeeded, so a failed run is repeated.

The catalog must already have the `bronze`, `silver`, `gold` and `utils` schemas and the `landing.files` volume.

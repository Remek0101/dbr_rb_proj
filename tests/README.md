# Tests

## Run them

```powershell
.venv-local\Scripts\python.exe -m pytest                    # all tests
.venv-local\Scripts\python.exe -m pytest tests/test_1_basics.py   # one file
.venv-local\Scripts\python.exe -m pytest -k penalty         # tests with "penalty" in the name
.venv-local\Scripts\python.exe -m pytest -v                 # show every test name
```

## Read them in this order

| File | What it shows |
|---|---|
| `test_1_basics.py` | a plain test: input, call, assert |
| `test_2_helpers.py` | tests with small Spark DataFrames |
| `test_3_silver.py` | running a whole notebook on made-up rows |
| `test_4_gold.py` | the same for gold |
| `test_5_next_run_date.py` | testing a decision the job makes |

Setup files you can ignore at first: `conftest.py`, `spark_session.py`, `fake_databricks.py`.

## Words you will see

- **test**: any function whose name starts with `test_`, in a file whose name starts with `test_`.
- **assert**: "this must be true". If it is not, the test fails and pytest shows both values.
- **fixture**: something a test gets by naming it as an argument, such as `spark` or `notebook`.
- **GIVEN / WHEN / THEN**: prepare input, run the code, check the result.

## Write your own

1. Pick a rule you expect, for example "a team name is trimmed".
2. Name the test after the rule: `def test_team_name_is_trimmed(spark, notebook):`
3. Give the smallest input that shows it.
4. Assert the result.
5. Break the code on purpose once and check that the test fails. A test that cannot fail proves nothing.

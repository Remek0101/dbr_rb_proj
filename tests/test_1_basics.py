"""Start here. The simplest tests: no Spark data, just a function and its answer.

Every test follows the same three steps:
    1. GIVEN  - prepare the input
    2. WHEN   - call the code you want to test
    3. THEN   - assert (check) the result is what you expect

A test passes when every `assert` is true.
"""

from datetime import date

from dbr_rb_proj.helpers import resolve_run_date


def test_a_given_date_is_returned_unchanged():
    # GIVEN
    text = "2026-05-12"

    # WHEN
    result = resolve_run_date(text)

    # THEN
    assert result == "2026-05-12"


def test_an_empty_date_becomes_a_monday():
    result = resolve_run_date("")

    assert date.fromisoformat(result).weekday() == 0  # 0 means Monday

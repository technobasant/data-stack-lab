"""The recorded Snowflake run did what the documented semantics predict. The account run
cannot happen in CI; this checks the published files agree."""

import json
from pathlib import Path

RESULTS = Path(__file__).resolve().parents[1] / "results"


def _plan() -> dict:
    return json.loads((RESULTS / "snowflake-plan.json").read_text())


def _run() -> dict:
    return json.loads((RESULTS / "snowflake.json").read_text())


def test_account_run_matches_prediction() -> None:
    plan, run = _plan(), _run()
    assert {name: v["observed"] for name, v in run["loading"].items()} == plan["predicted"]
    assert {name: v["predicted"] for name, v in run["loading"].items()} == plan["predicted"]
    assert all(v["matches_prediction"] for v in run["loading"].values())
    assert run["matches_prediction"] is True


def test_snowpipe_skipped_the_paths_the_plan_says() -> None:
    plan, run = _plan(), _run()
    assert [r["skipped"] for r in run["snowpipe_runs"]] == [
        r["snowpipe_skipped"] for r in plan["runs"]
    ]
    assert [r["submitted"] for r in run["snowpipe_runs"]] == [
        r["snowpipe_submitted"] for r in plan["runs"]
    ]
    assert run["snowpipe_skipped_matches_prediction"] is True


def test_only_copy_into_with_merge_is_exact() -> None:
    run = _run()
    exact = [
        name
        for name, v in run["loading"].items()
        if v["observed"]["missing_events"] == 0 and v["observed"]["duplicate_rows"] == 0
    ]
    assert exact == ["copy_into_merge"]

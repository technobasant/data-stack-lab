"""The dbt project, unchanged, on Snowflake: the same replay, the same build, the same score.

scripts/warehouse.py builds the project on DuckDB by replaying 13 monthly account extracts
through `dbt snapshot` and then running `dbt build`. databricks/dbt_build.py does the same
on a Databricks SQL warehouse. This does it in a Snowflake database: the raw files go to an
internal stage (RAW.FILES), each extract replaces RAW.ACCOUNTS before its snapshot, and the
other sources are loaded before the build. Then the revenue questions of scripts/measure.py
are asked of the Snowflake marts and the answers compared with the published DuckDB figures
in results/dbt-scd2.json, in total and plan by plan.

    uv run --group snowflake python snowflake/dbt_build.py   # writes results/dbt-snowflake.json

dbt runs as `uvx --from dbt-snowflake==1.12.5 --with dbt-core==1.12.5 dbt` (set DBT to
override), in its own environment, like the Databricks adapter. 1.12.5 was chosen as the
newest dbt-snowflake release on PyPI that is not a pre-release (1.13.0b1 is a beta) when
this was written (2026-12-01); it requires dbt-core>=1.10.0rc0,<2, so it accepts the
dbt-core 1.12.5 the rest of the project runs, and `uvx --from dbt-snowflake==1.12.5 --with
dbt-core==1.12.5 dbt --version` reports core 1.12.5 and snowflake 1.12.5.

Needs SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_FILE (an unencrypted key for
key-pair authentication), SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE and SNOWFLAKE_DATABASE. The
role must own the database: the schemas RAW (never dropped) and STAGING, SNAPSHOTS, MARTS
and QUALITY (dropped with CASCADE before every run, then rebuilt by dbt) are created in it.
The results file holds none of the account, the user, a query id or a local path; a run
that would write one refuses to.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import tempfile
import time
from pathlib import Path

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
DATA = Path(os.environ.get("DATA_DIR", ROOT / "data"))
RESULT = ROOT / "results" / "dbt-snowflake.json"
DUCKDB_RESULT = ROOT / "results" / "dbt-scd2.json"
DBT_DIR = ROOT / "dbt"
DB = os.environ.get("SNOWFLAKE_DATABASE", "")
STAGE = f"{DB}.RAW.FILES"
PARQUET = f"{DB}.RAW.PARQUET_LOGICAL"
SOURCES = ("plans", "users", "invoices", "events")
TRUTH = ("invoice_plans", "account_history")
LAYERS = ("STAGING", "SNAPSHOTS", "MARTS", "QUALITY")
# What the project needed to build here: nothing. The contracts already say `string` (the
# Databricks change), and every other type Snowflake was asked for it understood.
CHANGES: list[str] = []

DEFAULT_DBT = "uvx --from dbt-snowflake==1.12.5 --with dbt-core==1.12.5 dbt"


def forbidden() -> list[str]:
    """What the results file must not hold: the account (and its parts), the user, and the
    home directory (which holds this checkout, the key and the tool caches)."""
    account = os.environ.get("SNOWFLAKE_ACCOUNT", "")
    found = [account, *re.split(r"[-.]", account), os.environ.get("SNOWFLAKE_USER", ""),
             str(Path.home()), str(ROOT)]  # fmt: skip
    return [f for f in found if len(f) >= 4]


def redact(text: str) -> str:
    """Tool output with the account, the user and any path under the home directory blanked."""
    for word in sorted(forbidden(), key=len, reverse=True):
        text = re.sub(re.escape(word), "<redacted>", text, flags=re.IGNORECASE)
    return text


class Snowflake:
    """One key-pair session; `sql` returns the rows."""

    def __init__(self) -> None:
        import snowflake.connector  # the snowflake dependency group

        self.conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
            private_key_file=str(Path(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]).expanduser()),
            role=os.environ["SNOWFLAKE_ROLE"], warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            database=DB, session_parameters={"TIMEZONE": "UTC"},
            enable_server_session_keep_alive_auto_detection=False,
        )  # fmt: skip

    def sql(self, statement: str) -> list[list]:
        cursor = self.conn.cursor()
        try:
            cursor.execute(statement)
            return [list(r) for r in cursor.fetchall()]
        finally:
            cursor.close()

    def staged_size(self, remote: str) -> int | None:
        """Size of `remote` in the stage, or None. LIST matches a prefix, so compare the name."""
        for name, size, *_ in self.sql(f"LIST '@{STAGE}/{remote}'"):
            if name.lower().endswith(remote.lower()):
                return int(size)
        return None

    def put_once(self, local: Path, remote: str) -> None:
        """Upload a file unless the stage already holds one of the same size. Parquet is
        already compressed, so the stage keeps it byte for byte (AUTO_COMPRESS = FALSE)."""
        if self.staged_size(remote) == local.stat().st_size:
            return
        folder = remote.rpartition("/")[0]
        self.sql(f"PUT 'file://{local}' '@{STAGE}/{folder}' AUTO_COMPRESS = FALSE OVERWRITE = TRUE")

    def load(self, table: str, remote: str, local: Path) -> None:
        """Replace RAW.<table> with the staged parquet file. INFER_SCHEMA names the columns
        as the file does (lowercase), which Snowflake would then keep as quoted identifiers
        that dbt's unquoted `raw.accounts` never finds; so the template uppercases them. The
        file format reads parquet logical types, so timestamps arrive as TIMESTAMP_NTZ
        rather than as integers. COPY INTO then matches file columns to table columns by
        name, case-insensitively."""
        folder, _, name = remote.rpartition("/")
        location = f"@{STAGE}/{folder}/" if folder else f"@{STAGE}/"
        self.sql(
            f"CREATE OR REPLACE TABLE {DB}.RAW.{table.upper()} USING TEMPLATE ("
            "SELECT ARRAY_AGG(OBJECT_CONSTRUCT('COLUMN_NAME', UPPER(COLUMN_NAME), "
            "'TYPE', TYPE, 'NULLABLE', NULLABLE)) WITHIN GROUP (ORDER BY ORDER_ID) "
            f"FROM TABLE(INFER_SCHEMA(LOCATION => '{location}', FILES => ('{name}'), "
            f"FILE_FORMAT => '{PARQUET}')))"
        )
        self.sql(
            f"COPY INTO {DB}.RAW.{table.upper()} FROM '{location}' FILES = ('{name}') "
            f"FILE_FORMAT = (FORMAT_NAME = '{PARQUET}') MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
            "ON_ERROR = ABORT_STATEMENT"
        )
        loaded = self.sql(f"SELECT COUNT(*) FROM {DB}.RAW.{table.upper()}")[0][0]
        expected = pq.ParquetFile(local).metadata.num_rows
        if loaded != expected:
            raise RuntimeError(f"RAW.{table}: {loaded} rows loaded, the file has {expected}")


def dbt(*args: str) -> tuple[float, dict]:
    """Run one dbt invocation with its own --target-path, so a crash that leaves no
    run_results.json is never mistaken for a previous invocation's (passing) one."""
    command = shlex.split(os.environ.get("DBT", DEFAULT_DBT))
    started = time.perf_counter()
    with tempfile.TemporaryDirectory() as target_path:
        run = subprocess.run(
            [*command, *args, "--target", "snowflake", "--project-dir", ".",
             "--profiles-dir", ".", "--target-path", target_path],
            cwd=DBT_DIR, capture_output=True, text=True,
        )  # fmt: skip
        took = round(time.perf_counter() - started, 1)
        run_results = Path(target_path) / "run_results.json"
        results = json.loads(run_results.read_text())["results"] if run_results.exists() else []
    statuses: dict = {}
    for r in results:
        kind = r["unique_id"].split(".")[0]
        statuses.setdefault(kind, {}).setdefault(r["status"], 0)
        statuses[kind][r["status"]] += 1
    failed = [{"node": r["unique_id"], "message": redact((r.get("message") or "")[:400])}
              for r in results if r["status"] in ("error", "fail")]  # fmt: skip
    if run.returncode != 0 and not failed:
        failed = [{"node": "dbt", "message": redact((run.stdout + run.stderr)[-1500:])}]
    return took, {"statuses": statuses, "failed": failed}


# Snowflake does not accept the aggregate `FILTER (WHERE ...)` clause or a named WINDOW
# clause, which the DuckDB and Databricks versions of these two questions use. They are
# written here with COUNT_IF, SUM(IFF(...)) and the window inline; the questions are the same.
REVENUE = f"""
with attributed as (
    select f.invoice_id, f.amount_usd, billed.plan_name as type2_plan,
           cur.plan_name as type1_plan, p.plan_name as true_plan
    from {DB}.marts.fct_invoices f
    join {DB}.marts.dim_account billed on billed.account_key = f.account_key
    join {DB}.marts.dim_account cur on cur.account_id = f.account_id and cur.is_current
    join {DB}.raw.invoice_plans t on t.invoice_id = f.invoice_id
    join {DB}.marts.dim_plan p on p.plan_id = t.plan_id
)
select count(*) as invoices,
       sum(amount_usd)::double as revenue_usd,
       count_if(type2_plan = true_plan) as type2_invoices_right,
       count_if(type1_plan = true_plan) as type1_invoices_right,
       coalesce(sum(iff(type2_plan <> true_plan, amount_usd, null)), 0)::double
           as type2_usd_on_wrong_plan,
       coalesce(sum(iff(type1_plan <> true_plan, amount_usd, null)), 0)::double
           as type1_usd_on_wrong_plan
from attributed
"""

# Plan by plan: the Type 2 revenue (each invoice on the plan its account had when it was
# billed) and the true revenue (the generator's plan), as scripts/measure.py's by_plan asks it.
BY_PLAN = f"""
with attributed as (
    select f.amount_usd, billed.plan_name as type2_plan, p.plan_name as true_plan
    from {DB}.marts.fct_invoices f
    join {DB}.marts.dim_account billed on billed.account_key = f.account_key
    join {DB}.raw.invoice_plans t on t.invoice_id = f.invoice_id
    join {DB}.marts.dim_plan p on p.plan_id = t.plan_id
),
t as (select true_plan as plan, sum(amount_usd) as usd from attributed group by 1),
two as (select type2_plan as plan, sum(amount_usd) as usd from attributed group by 1)
select p.plan_name as plan,
       coalesce(two.usd, 0)::double as type2_usd,
       coalesce(t.usd, 0)::double as true_usd
from {DB}.marts.dim_plan p
left join t on t.plan = p.plan_name
left join two on two.plan = p.plan_name
order by p.plan_id
"""

MODEL = f"""
with v as (
    select *, lag(plan_id) over (partition by account_id order by valid_from) as prev_plan,
           lag(status) over (partition by account_id order by valid_from) as prev_status,
           lag(country) over (partition by account_id order by valid_from) as prev_country
    from {DB}.marts.dim_account
)
select count(distinct account_id) as accounts,
       count(*) as account_versions,
       count_if(version_number > 1 and plan_id = prev_plan
                and status = prev_status and country = prev_country)
           as versions_same_as_previous
from v
"""

MODEL_COLUMNS = ("accounts", "account_versions", "versions_same_as_previous")
REVENUE_COLUMNS = ("invoices", "revenue_usd", "type2_invoices_right", "type1_invoices_right",
                   "type2_usd_on_wrong_plan", "type1_usd_on_wrong_plan")  # fmt: skip


def score(sf: Snowflake) -> dict:
    model = sf.sql(MODEL)[0]
    revenue = sf.sql(REVENUE)[0]
    return {
        "model": {k: float(v) for k, v in zip(MODEL_COLUMNS, model, strict=True)},
        "revenue": {
            **{k: float(v) for k, v in zip(REVENUE_COLUMNS, revenue, strict=True)},
            "by_plan": [
                {"plan": plan, "type2_usd": float(two), "true_usd": float(true)}
                for plan, two, true in sf.sql(BY_PLAN)
            ],  # fmt: skip
        },
    }


def compare(got: dict, duck: dict) -> tuple[dict, dict]:
    """The model and revenue figures against DuckDB's, and the by-plan figures against
    revenue.by_plan: the same plans, and each plan's Type 2 and true revenue within half a cent."""
    same = {k: got["model"][k] == float(duck["model"][k]) for k in MODEL_COLUMNS}
    for k in REVENUE_COLUMNS:
        same[k] = abs(got["revenue"][k] - float(duck["revenue"][k])) < 0.005
    want = {p["plan"]: p for p in duck["revenue"]["by_plan"]}
    have = {p["plan"]: p for p in got["revenue"]["by_plan"]}
    by_plan = {"plans": sorted(have) == sorted(want)}
    for plan in sorted(want):
        for k in ("type2_usd", "true_usd"):
            by_plan[f"{plan}.{k}"] = plan in have and abs(have[plan][k] - want[plan][k]) < 0.005
    return same, by_plan


def main() -> None:
    if not DB:
        raise SystemExit("SNOWFLAKE_DATABASE is not set: the database whose schemas this replaces")
    sf = Snowflake()
    sf.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}.RAW")
    for schema in LAYERS:
        sf.sql(f"DROP SCHEMA IF EXISTS {DB}.{schema} CASCADE")
    sf.sql(f"CREATE STAGE IF NOT EXISTS {STAGE}")
    sf.sql(f"CREATE OR REPLACE FILE FORMAT {PARQUET} TYPE = PARQUET USE_LOGICAL_TYPE = TRUE")
    extracts = sorted((DATA / "raw" / "accounts").glob("extract_date=*.parquet"))
    files = {f"accounts/{f.name}": f for f in extracts}
    files |= {f"{name}.parquet": DATA / "raw" / f"{name}.parquet" for name in SOURCES}
    files |= {f"truth/{name}.parquet": DATA / "truth" / f"{name}.parquet" for name in TRUTH}
    for remote, local in files.items():
        sf.put_once(local, remote)
    version, region = sf.sql("SELECT CURRENT_VERSION(), CURRENT_REGION()")[0]
    result: dict = {
        "snowflake_version": version, "region": region, "edition": "Enterprise",
        "warehouse_size": "X-Small", "adapter": "dbt-snowflake 1.12.5",
        "changes_to_the_project": CHANGES, "snapshots": [],
    }  # fmt: skip
    for f in extracts:
        day = f.stem.split("=")[1]
        sf.load("accounts", f"accounts/{f.name}", f)
        took, outcome = dbt("snapshot")
        result["snapshots"].append({"extract": day, "seconds": took, **outcome})
        print(f"snapshot {day} {took:6.1f} s {outcome['statuses']}", flush=True)
        if outcome["failed"]:
            print(json.dumps(outcome["failed"], indent=1)[:3000])
            break
    else:
        for name in SOURCES:
            sf.load(name, f"{name}.parquet", files[f"{name}.parquet"])
        for name in TRUTH:
            sf.load(name, f"truth/{name}.parquet", files[f"truth/{name}.parquet"])
        took, outcome = dbt("build", "--exclude", "resource_type:snapshot")
        result["build"] = {"seconds": took, **outcome}
        print(f"build {took:6.1f} s {outcome['statuses']}", flush=True)
        if outcome["failed"]:
            print(json.dumps(outcome["failed"], indent=1)[:3000])
        else:
            result["score"] = score(sf)
            duck = json.loads(DUCKDB_RESULT.read_text())
            same, by_plan = compare(result["score"], duck)
            result["matches_duckdb"] = same
            result["by_plan_matches_duckdb"] = by_plan
            print(json.dumps(result["score"]), "\nmatches duckdb:", same,
                  "\nby plan matches duckdb:", by_plan)  # fmt: skip
    text = json.dumps(result, indent=2) + "\n"
    leaked = [w for w in forbidden() if w.lower() in text.lower()]
    if leaked:
        raise RuntimeError(
            f"refusing to write {RESULT.name}: it holds {len(leaked)} identifying value(s)"
        )
    RESULT.write_text(text)
    sf.conn.close()
    print(f"wrote {RESULT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()

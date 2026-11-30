"""Loading the same daily files on Snowflake five ways.

The deliveries are the Databricks project's, unchanged: ten days of September's events as
one file a day, with the same four things that happen to real deliveries (a day re-sent
under another name, an upload that stops at 40% and is replaced on the next day under the
same name, a third of a day arriving two days late, a day's load run twice). They land in
an internal named stage, `DELIVERIES.LANDING`, under `events/`. The files, their names and
the scoring are `databricks/run.py`'s, imported rather than copied.

Five loaders run after each delivery run (eleven runs, with the 9 Sep re-run), and their
final tables are scored against the events that were meant to arrive:

  insert_by_name   INSERT INTO ... SELECT FROM @LANDING/events/ (PATTERN => 'events-<day>')
  copy_into        COPY INTO over the whole folder (MATCH_BY_COLUMN_NAME)
  copy_into_merge  copy_into, then MERGE on event_id into a second table
  snowpipe         a pipe without AUTO_INGEST, fed through the Snowpipe REST API: after each
                   run's uploads, the files delivered in that run are submitted with
                   insertFiles (on the 9 Sep re-run, the day's file again), and the run waits
                   until the pipe has loaded every file the API did not skip
  snowpipe_merge   snowpipe, then MERGE on event_id

Each loader's outcome is also predicted locally, from the documented semantics alone
(`predict`). CI checks the plan against results/snowflake-plan.json with no account; the
live run records what Snowflake did in results/snowflake.json and fails if it differs from
the prediction.

    python snowflake/run.py --plan            # write results/snowflake-plan.json
    python snowflake/run.py --plan --check    # what CI runs
    python snowflake/run.py                   # plan, then load on the account

The live run needs SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_FILE (an
unencrypted PKCS8 key registered on the user), SNOWFLAKE_ROLE, SNOWFLAKE_WAREHOUSE and
SNOWFLAKE_DATABASE in the environment, and the snowflake dependency group. It creates
(replacing) the schema DELIVERIES in that database and touches nothing else.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import json
import os
import re
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from datetime import date
from pathlib import Path


def _import_databricks_run():
    """databricks/run.py under its own module name, so two files called run.py never
    collide. It imports duckdb at the top and the Databricks packages only when it connects."""
    path = Path(__file__).resolve().parents[1] / "databricks" / "run.py"
    spec = importlib.util.spec_from_file_location("data_stack_lab_databricks_run", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look their module up here
    spec.loader.exec_module(module)
    return module


dbx = _import_databricks_run()
ROOT, DATA, DAYS, COLUMNS = dbx.ROOT, dbx.DATA, dbx.DAYS, dbx.COLUMNS
DUPLICATE_DAY, TRUNCATED_DAY, LATE_DAY, RERUN_DAY = (
    dbx.DUPLICATE_DAY,
    dbx.TRUNCATED_DAY,
    dbx.LATE_DAY,
    dbx.RERUN_DAY,
)
schedule, score = dbx.schedule, dbx.score
dbx.WORK = DATA / "snowflake"  # the same file versions, written under this project's folder

PLAN = ROOT / "results" / "snowflake-plan.json"
RESULT = ROOT / "results" / "snowflake.json"
OBSERVED = ROOT / "results" / "snowflake-observed.json"

SCHEMA = "DELIVERIES"
STAGE, FILE_FORMAT, PIPE = "LANDING", "PARQUET_FORMAT", "EVENTS_PIPE"
FOLDER = "events/"
LOADERS = ("insert_by_name", "copy_into", "copy_into_merge", "snowpipe", "snowpipe_merge")
PIPE_TIMEOUT_S = 300  # per run: the pipe must have loaded every file the API accepted
POLL_S = 5
TYPES = (
    "event_id varchar, user_id bigint, account_id bigint, event_type varchar, "
    "platform varchar, event_at timestamp_ltz, received_at timestamp_ltz"
)


def pipe_submits(day: date, delivered: list) -> list[str]:
    """The paths an operator's run submits to the pipe: the files it delivered, or, for a
    re-run with nothing new, the day's file again."""
    return [f.name for f in delivered] or [f"events-{day}.parquet"]


def simulate(ids: dict[str, list[str]]) -> tuple[dict[str, list[str]], list[list[str]]]:
    """Each loader's table, and the paths the Snowpipe API skips in each run."""
    landing: dict[str, str] = {}  # file name -> version staged now
    copied: dict[str, str] = {}  # COPY INTO's load metadata: name -> version it loaded
    piped: set[str] = set()  # the pipe's record of paths it has received
    tables: dict[str, list[str]] = {name: [] for name in LOADERS}
    skipped: list[list[str]] = []
    for day, files in schedule():
        for f in files:
            landing[f.name] = f.version
        for name, version in sorted(landing.items()):
            if name.startswith(f"events-{day}"):
                tables["insert_by_name"] += ids[version]
            if copied.get(name) != version:  # new path, or the file changed and was staged again
                copied[name] = version
                tables["copy_into"] += ids[version]
        run_skipped = []
        for name in pipe_submits(day, files):
            if name in piped:
                run_skipped.append(name)
            else:
                piped.add(name)
                tables["snowpipe"] += ids[landing[name]]  # the pipe loads what is staged now
        skipped.append(run_skipped)
    tables["copy_into_merge"] = sorted(set(tables["copy_into"]))
    tables["snowpipe_merge"] = sorted(set(tables["snowpipe"]))
    return tables, skipped


def predict(ids: dict[str, list[str]]) -> dict:
    """What each loader ends with, from Snowflake's documented semantics.

    A query over the stage reads what its PATTERN matches when it runs, so the plain INSERT
    loads each day's files by name and never meets a late file or a corrected one (the
    same as read_files on Databricks).

    COPY INTO keeps load metadata on the table: the file's name, size and ETag. A path
    already loaded is skipped, "To reload the data, you must either specify FORCE = TRUE or
    modify the file and stage it again, which generates a new checksum" (COPY INTO <table>,
    usage notes). The corrected file, staged again under the same name with other content,
    is loaded again in full.

    A pipe keeps its own load metadata, by path and name, for 14 days, and "ignores any
    staged file whose path and name match a file in this record, even if the file was
    modified and has a different ETag" (Snowpipe, load history). insertFiles with
    showSkippedFiles lists the paths the pipe already received in the last 14 days, and the
    corrected file, under a name it has seen, is one of them. MERGE inserts event ids it
    has not seen."""
    tables, _ = simulate(ids)
    expected = set(ids["expected"])
    return {name: score(rows, expected) for name, rows in tables.items()}


def plan(ids: dict[str, list[str]]) -> dict:
    _, skipped = simulate(ids)
    runs = [
        {
            "day": str(day),
            "delivered": [f"{f.name} <- {f.version}" for f in files],
            "snowpipe_submitted": pipe_submits(day, files),
            "snowpipe_skipped": run_skipped,
        }
        for (day, files), run_skipped in zip(schedule(), skipped, strict=True)
    ]
    return {
        "days": f"{DAYS[0]}..{DAYS[-1]}",
        "expected_events": len(ids["expected"]),
        "incidents": {
            "duplicate_file_rows": len(ids[f"{DUPLICATE_DAY}"]),
            "truncated_delivered": len(ids[f"{TRUNCATED_DAY}-first-40pct"]),
            "truncated_full": len(ids[f"{TRUNCATED_DAY}"]),
            "late_rows": len(ids[f"{LATE_DAY}-late"]),
            "rerun_day_rows": len(ids[f"{RERUN_DAY}"]),
        },
        "runs": runs,
        "predicted": predict(ids),
    }


def jwt_names(account: str, user: str) -> tuple[str, str]:
    """The account part and the user as a key-pair JWT wants them: upper case, and for an
    account locator, without the region (the part before the first period)."""
    return account.split(".")[0].upper(), user.upper()


class Account:
    """One session on the account, and the Snowpipe REST endpoint beside it."""

    def __init__(self) -> None:
        import snowflake.connector

        self.key_file = Path(os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]).expanduser()
        self.database = os.environ["SNOWFLAKE_DATABASE"]
        self.warehouse = os.environ["SNOWFLAKE_WAREHOUSE"]
        self.conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            private_key_file=str(self.key_file),
            role=os.environ["SNOWFLAKE_ROLE"],
            warehouse=self.warehouse,
            database=self.database,
            session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "data-stack-lab-deliveries"},
            application="data-stack-lab",
            enable_server_session_keep_alive_auto_detection=False,
        )
        self.sql("use secondary roles none")

    def sql(self, statement: str) -> list[tuple]:
        cur = self.conn.cursor()
        try:
            cur.execute(statement)
            return [tuple(r) for r in cur.fetchall()] if cur.description else []
        finally:
            cur.close()

    def put(self, local: Path, name: str) -> None:
        """Upload `local` as events/<name>, uncompressed, replacing a file of that name."""
        with tempfile.TemporaryDirectory() as tmp:
            staged = Path(tmp) / name
            shutil.copyfile(local, staged)
            rows = self.sql(
                f"put 'file://{staged}' @{SCHEMA}.{STAGE}/{FOLDER} "
                "auto_compress = false overwrite = true"
            )
        if [r[6] for r in rows] != ["UPLOADED"]:
            raise RuntimeError(f"PUT of {name} did not upload: {rows}")

    # -- Snowpipe REST API --------------------------------------------------------------

    def jwt(self) -> str:
        """A key-pair JWT: iss = <ACCOUNT>.<USER>.SHA256:<fingerprint of the public key>,
        sub = <ACCOUNT>.<USER>, valid for under an hour. Signed RS256 with `cryptography`,
        which the connector installs; no JWT library is needed for three claims."""
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding

        def b64url(data: bytes) -> str:
            return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

        key = serialization.load_pem_private_key(self.key_file.read_bytes(), password=None)
        der = key.public_key().public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(der).digest()).decode()
        account, user = jwt_names(os.environ["SNOWFLAKE_ACCOUNT"], os.environ["SNOWFLAKE_USER"])
        now = int(time.time())
        claims = {
            "iss": f"{account}.{user}.{fingerprint}",
            "sub": f"{account}.{user}",
            "iat": now,
            "exp": now + 3300,
        }
        signing_input = ".".join(
            b64url(json.dumps(part, separators=(",", ":")).encode())
            for part in ({"alg": "RS256", "typ": "JWT"}, claims)
        )
        signature = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
        return f"{signing_input}.{b64url(signature)}"

    def insert_files(self, paths: list[str]) -> dict:
        """POST the paths to the pipe's insertFiles endpoint; the response, with the paths
        the pipe skipped because it received them in the last 14 days."""
        pipe = f"{self.database}.{SCHEMA}.{PIPE}"
        url = (
            f"https://{self.conn.host}/v1/data/pipes/{pipe}/insertFiles"
            f"?requestId={uuid.uuid4()}&showSkippedFiles=true"
        )
        request = urllib.request.Request(
            url,
            data=json.dumps({"files": [{"path": p} for p in paths]}).encode(),
            method="POST",
            headers={
                "Authorization": f"Bearer {self.jwt()}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                body = json.load(response)
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"insertFiles returned {e.code}: {e.read()[:500]!r}") from e
        if body.get("responseCode") != "SUCCESS":
            raise RuntimeError(f"insertFiles: {body}")
        return body

    def pipe_history(self, since: str) -> list[dict]:
        """What the pipe has loaded into its table since `since`, file by file."""
        rows = self.sql(
            "select file_name, status, row_count, first_error_message "
            f"from table({self.database}.information_schema.copy_history("
            f"table_name => '{SCHEMA}.SNOWPIPE', start_time => '{since}'::timestamp_ltz)) "
            "order by last_load_time"
        )
        return [
            {
                "file": str(name).rsplit("/", 1)[-1],
                "status": status,
                "rows": rows_,
                "error": error,
            }
            for name, status, rows_, error in rows
        ]

    def wait_for_pipe(self, required: set[str], since: str) -> list[dict]:
        """Until the pipe has nothing pending and has loaded every file in `required`.
        Raises on a failed load or after PIPE_TIMEOUT_S."""
        deadline = time.monotonic() + PIPE_TIMEOUT_S
        pipe = f"{self.database}.{SCHEMA}.{PIPE}"
        while True:
            pipe_status = json.loads(self.sql(f"select system$pipe_status('{pipe}')")[0][0])
            history = self.pipe_history(since)
            failed = [h for h in history if h["status"] != "Loaded"]
            if failed:
                raise RuntimeError(f"the pipe did not load cleanly: {failed}")
            loaded = {h["file"] for h in history}
            pending = pipe_status.get("pendingFileCount")
            if pending == 0 and required <= loaded:
                return history
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"the pipe did not finish in {PIPE_TIMEOUT_S}s: pendingFileCount={pending}, "
                    f"state={pipe_status.get('executionState')}, "
                    f"not yet loaded={sorted(required - loaded)}, history={history}"
                )
            time.sleep(POLL_S)


def reset(acct: Account) -> None:
    acct.sql(f"create or replace schema {SCHEMA}")
    acct.sql(f"use schema {SCHEMA}")
    acct.sql(f"create file format {FILE_FORMAT} type = parquet use_logical_type = true")
    acct.sql(f"create stage {STAGE} file_format = (format_name = '{SCHEMA}.{FILE_FORMAT}')")
    for loader in LOADERS:
        acct.sql(f"create table {loader} ({TYPES})")


def create_pipe(acct: Account) -> None:
    acct.sql(
        f"create pipe {PIPE} as copy into {SCHEMA}.snowpipe from @{SCHEMA}.{STAGE}/{FOLDER} "
        "match_by_column_name = case_insensitive"
    )


def merge(acct: Account, target: str, source: str) -> None:
    columns = [c.strip() for c in COLUMNS.split(",")]
    values = ", ".join(f"s.{c}" for c in columns)
    acct.sql(
        f"""merge into {SCHEMA}.{target} t
        using (select {COLUMNS} from {SCHEMA}.{source}
               qualify row_number() over (partition by event_id order by received_at) = 1) s
        on t.event_id = s.event_id
        when not matched then insert ({COLUMNS}) values ({values})"""
    )


def stage_select() -> str:
    """The staged Parquet's columns by name, cast to the table's types."""
    casts = {
        "event_id": "varchar",
        "user_id": "bigint",
        "account_id": "bigint",
        "event_type": "varchar",
        "platform": "varchar",
        "event_at": "timestamp_ltz",
        "received_at": "timestamp_ltz",
    }
    return ", ".join(f"$1:{c}::{t}" for c, t in casts.items())


def run_insert_by_name(acct: Account, day: date) -> None:
    acct.sql(
        f"insert into {SCHEMA}.insert_by_name ({COLUMNS}) select {stage_select()} "
        f"from @{SCHEMA}.{STAGE}/{FOLDER} (file_format => '{SCHEMA}.{FILE_FORMAT}', "
        f"pattern => '.*events-{day}.*[.]parquet')"
    )


def run_copy_into(acct: Account) -> dict[str, int]:
    """COPY INTO over the whole folder; the files it loaded, with their row counts."""
    rows = acct.sql(
        f"copy into {SCHEMA}.copy_into from @{SCHEMA}.{STAGE}/{FOLDER} "
        "match_by_column_name = case_insensitive"
    )
    loaded = {}
    for row in rows:
        if len(row) >= 4 and row[1] == "LOADED":  # 'Copy executed with 0 files processed.'
            loaded[str(row[0]).rsplit("/", 1)[-1]] = row[3]
    return loaded


def run_snowpipe(acct: Account, day: date, delivered: list, since: str) -> tuple[dict, float]:
    """Submit this run's files; wait for the pipe to load the ones it accepted."""
    started = time.perf_counter()
    paths = pipe_submits(day, delivered)
    response = acct.insert_files(paths)
    skipped = sorted(response.get("skippedFiles") or [])
    unmatched = response.get("unmatchedPatternFiles") or []
    if unmatched:
        raise RuntimeError(f"the pipe's COPY pattern did not match {unmatched}")
    history = acct.wait_for_pipe({p for p in paths if p not in skipped}, since)
    return {
        "day": str(day),
        "submitted": paths,
        "skipped": skipped,
        "loaded_so_far": [{"file": h["file"], "rows": h["rows"]} for h in history],
    }, time.perf_counter() - started


def read_back(acct: Account, expected: set[str]) -> dict[str, dict]:
    return {
        loader: score([r[0] for r in acct.sql(f"select event_id from {SCHEMA}.{loader}")], expected)
        for loader in LOADERS
    }


def load(acct: Account, ids: dict[str, list[str]]) -> dict:
    since = acct.sql("select dateadd('minute', -2, current_timestamp())::string")[0][0]
    reset(acct)
    create_pipe(acct)
    files = dbx.WORK / "files"
    seconds = {loader: 0.0 for loader in LOADERS}
    pipe_runs: list[dict] = []
    copy_runs: list[dict] = []
    try:
        for day, delivered in schedule():
            for f in delivered:
                acct.put(files / f"{f.version}.parquet", f.name)
            for loader in LOADERS:
                started = time.perf_counter()
                if loader == "insert_by_name":
                    run_insert_by_name(acct, day)
                elif loader == "copy_into":
                    copy_runs.append({"day": str(day), "loaded": run_copy_into(acct)})
                elif loader == "copy_into_merge":
                    merge(acct, loader, "copy_into")
                elif loader == "snowpipe":
                    record, took = run_snowpipe(acct, day, delivered, since)
                    record["seconds"] = round(took, 1)
                    pipe_runs.append(record)
                elif loader == "snowpipe_merge":
                    merge(acct, loader, "snowpipe")
                seconds[loader] += time.perf_counter() - started
            print(f"  loaded {day} ({len(delivered)} file(s) delivered)", flush=True)
        observed = read_back(acct, set(ids["expected"]))
        history = acct.pipe_history(since)
    finally:
        acct.sql(f"drop pipe if exists {SCHEMA}.{PIPE}")
    return {
        "observed": observed,
        "copy_into_runs": copy_runs,
        "snowpipe_runs": pipe_runs,
        "snowpipe_history": [
            {"file": h["file"], "status": h["status"], "rows": h["rows"]} for h in history
        ],
        "seconds": {k: round(v, 1) for k, v in seconds.items()},
    }


def environment(acct: Account) -> dict:
    version = acct.sql("select current_version()")[0][0]
    region = acct.sql("select current_region()")[0][0]
    acct.sql(f"show warehouses like '{acct.warehouse}'")
    size = acct.sql('select "size" from table(result_scan(last_query_id()))')[0][0]
    return {"snowflake_version": version, "region": region, "warehouse_size": size}


def refuse_identifiers(text: str) -> None:
    """A results file must not hold the account, the user or a local path."""
    account = os.environ.get("SNOWFLAKE_ACCOUNT", "")
    words = [account, *account.replace(".", "-").split("-"), os.environ.get("SNOWFLAKE_USER", "")]
    found = [w for w in words if len(w) >= 4 and w.lower() in text.lower()]
    if found or re.search(r"/(?:Users|home)/", text):
        raise RuntimeError("the results file would hold an identifier or a local path")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan", action="store_true", help="only the local plan and prediction")
    ap.add_argument("--check", action="store_true", help="compare with the published files")
    args = ap.parse_args()

    ids = dbx.build_files()
    planned = plan(ids)
    text = json.dumps(planned, indent=2) + "\n"
    for name, p in planned["predicted"].items():
        print(f"predicted {name:<24} {p}")
    if args.check:
        if not PLAN.exists() or PLAN.read_text() != text:
            sys.exit(f"{PLAN.relative_to(ROOT)} does not match this run")
        print(f"matches {PLAN.relative_to(ROOT)}")
    else:
        PLAN.write_text(text)
    if args.plan:
        return

    acct = Account()
    try:
        env = environment(acct)
        print(
            f"account: Snowflake {env['snowflake_version']}, {env['region']}, "
            f"{env['warehouse_size']}"
        )
        run = load(acct, ids)
    finally:
        acct.conn.close()
    skipped_as_predicted = [r["skipped"] for r in run["snowpipe_runs"]] == [
        r["snowpipe_skipped"] for r in planned["runs"]
    ]
    loading = {
        name: {
            "predicted": planned["predicted"][name],
            "observed": run["observed"][name],
            "matches_prediction": run["observed"][name] == planned["predicted"][name],
        }
        for name in LOADERS
    }
    result = {
        **env,
        "loading": loading,
        "matches_prediction": all(v["matches_prediction"] for v in loading.values())
        and skipped_as_predicted,
        "snowpipe_skipped_matches_prediction": skipped_as_predicted,
        "copy_into_runs": run["copy_into_runs"],
        "snowpipe_runs": [
            {k: v for k, v in r.items() if k != "seconds"} for r in run["snowpipe_runs"]
        ],
        "snowpipe_history": run["snowpipe_history"],
    }
    for name, v in loading.items():
        print(f"observed  {name:<24} {v['observed']}  match={v['matches_prediction']}")
    for r in run["snowpipe_runs"]:
        print(f"  snowpipe {r['day']}: submitted {r['submitted']} skipped {r['skipped']}")
    out = json.dumps(result, indent=2) + "\n"
    timing = json.dumps(
        {
            "note": "one run; not compared",
            "snowpipe_seconds_per_run": [r["seconds"] for r in run["snowpipe_runs"]],
            **{f"load_{k}_s": v for k, v in run["seconds"].items()},
        },
        indent=2,
    )
    refuse_identifiers(out + timing)
    RESULT.write_text(out)
    OBSERVED.write_text(timing + "\n")
    if not result["matches_prediction"]:
        sys.exit("the account did not do what the documented semantics predict")


if __name__ == "__main__":
    main()

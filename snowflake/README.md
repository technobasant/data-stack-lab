# Snowflake: loading files that change, and the dbt project

The Snowflake project of [data-stack-lab](..). The same ten days of September's events as
the [Databricks project](../databricks) are delivered as daily files into an internal stage
and loaded five ways; then the dbt project is built on Snowflake and its revenue answers
compared with the published DuckDB figures. Method and figures:
[MEASUREMENTS](../MEASUREMENTS.md#snowflake-loading-files-that-change-and-the-dbt-project).

Snowflake Enterprise 10.42 on AWS, one X-Small warehouse, a named internal stage, Snowpipe
through its REST API. Driven from [`run.py`](run.py) and [`dbt_build.py`](dbt_build.py)
with snowflake-connector-python and key-pair authentication.

## 1. The corrected file: two loaders, two opposite failures

The deliveries are the Databricks project's, file for file: a day re-sent under another
name (2 Sep), an upload that stops at 40% and is corrected **under the same name** the
next day (4 and 5 Sep), a third of a day arriving two days late (6 Sep), and a day loaded
twice (9 Sep). After the tenth day each table is compared with the 29,095 events sent:

| Loader | Rows | Events missing | Duplicate rows |
|---|---:|---:|---:|
| `INSERT INTO … SELECT FROM @stage (PATTERN => 'events-<day>')` | 32,149 | 2,625 | 5,679 |
| `COPY INTO` | 33,090 | 0 | **3,995** |
| `COPY INTO`, then `MERGE` on `event_id` | **29,095** | **0** | **0** |
| Snowpipe | 30,361 | **1,638** | 2,904 |
| Snowpipe, then `MERGE` on `event_id` | 27,457 | **1,638** | 0 |

The two Snowflake loaders keep different records of what they have loaded, and the
producer's fix lands on opposite sides of them:

- **`COPY INTO`** keeps load metadata on the table: each file's name, size and ETag. A file
  "modified and staged again … generates a new checksum", so on 5 September it loaded the
  corrected file again, in full: nothing missing, but the 1,091 events of the first upload
  went in twice. A `MERGE` on the event key turned that into exactly the events sent.
- **Snowpipe** keeps load metadata on the pipe, by path, for 14 days, and "ignores any staged
  file whose path and name match a file in this record, even if the file was modified and
  has a different ETag". The REST API reported the corrected file as skipped, and the 1,638
  events the truncated upload lost never arrived: the same outcome as `COPY INTO` and Auto
  Loader on Databricks. No `MERGE` downstream can recover events that were never loaded.

Both handled the late file and the repeated run (the 9 Sep re-run loaded nothing). Neither
caught the re-sent duplicate by itself; that took the `MERGE`. Snowflake documents the
remedies for Snowpipe: send the fix under a new name, or load it with `COPY INTO`, in either case after deleting
the rows the first upload loaded, or they are counted twice.

As on Databricks, every outcome, and the paths Snowpipe would skip, is first predicted from
the documented semantics alone (`run.py --plan`, which CI re-checks exactly); the account
run reproduced the prediction.

## 2. The dbt project, on Snowflake

[`dbt_build.py`](dbt_build.py) builds the dbt project the way `scripts/warehouse.py` does
on DuckDB: the raw parquet files to an internal stage, the 13 monthly account extracts
replayed through `dbt snapshot` one at a time, then `dbt build`, with dbt-snowflake 1.12.5
(dbt-core 1.12.5) on the same warehouse. Then it asks the Snowflake marts the revenue
questions of `scripts/measure.py`.

| | DuckDB (published) | Snowflake |
|---|---:|---:|
| Models, data tests, unit tests passing | 11, 46, 3 | 11, 46, 3 |
| Account versions from 13 snapshots | 1,521 | 1,521 |
| Invoices on the plan they billed (Type 2) | 5,048 of 5,048 | 5,048 of 5,048 |
| Revenue on the wrong plan with Type 1 | $152,227 | $152,227 |
| Revenue by plan (Type 2 and true), four plans | | identical to the cent |
| One snapshot run, the build | about 2.5 s, 3.6 s | about 8 s, 13 s |

It needed no change to the project: the contract types were already `string` after the
Databricks port. Two things in loading did matter. Without `USE_LOGICAL_TYPE = TRUE` on the
parquet file format, Snowflake reads parquet timestamps as integers (`NUMBER(38,0)`)
rather than `TIMESTAMP_NTZ`. And `INFER_SCHEMA` keeps the files' lowercase column names,
which would need quoted identifiers; the tables are created with uppercased names so the
dbt sources resolve unquoted. The scoring SQL, which is not part of the project, needed
`COUNT_IF` and `IFF` in place of `FILTER (WHERE …)`, and an inline window in place of a
named `WINDOW` clause; Snowflake accepts neither. Figures in
[`results/dbt-snowflake.json`](../results/dbt-snowflake.json).

## Running it

From the repository root, after `make data`:

```bash
make snowflake                                             # the delivery test, about 5 minutes
uv run --group snowflake python snowflake/dbt_build.py     # the dbt project, about 3 minutes
uv run python snowflake/run.py --plan --check              # what CI runs: deliveries and predictions
```

Needs `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_FILE` (an unencrypted
PKCS#8 key registered on the user), `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE` and
`SNOWFLAKE_DATABASE`. The role needs to create schemas in that database. The delivery test
replaces the schema `DELIVERIES` (a stage, a file format, five tables and a pipe); it drops
the pipe at the end and leaves the stage and tables for inspection. `dbt_build.py` keeps `RAW` and its stage, and drops `STAGING`,
`SNAPSHOTS`, `MARTS` and `QUALITY` with `CASCADE` before rebuilding them. Snowpipe's REST
API authenticates with the same key pair; the role must be the user's default role.

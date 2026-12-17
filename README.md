# Airflow Redshift Orchestration

[![CI](https://github.com/cedricnjam/airflow-redshift-orchestration/actions/workflows/ci.yml/badge.svg)](https://github.com/cedricnjam/airflow-redshift-orchestration/actions/workflows/ci.yml)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.1-017CEE)
![Python](https://img.shields.io/badge/python-3.12-blue)
![License](https://img.shields.io/badge/license-MIT-green)

An Apache Airflow pipeline that stages daily music-streaming event files and song metadata from Amazon S3 into Amazon Redshift, builds a star schema with ELT SQL, and fails the run when data quality checks do not pass.

## Pipeline Orchestration

```mermaid
flowchart LR
    B([begin]) --> C[create_tables]
    C --> SE[staging.stage_events]
    C --> SS[staging.stage_songs]
    SE --> F[load_songplays]
    SS --> F
    F --> U[dimensions.load_users]
    F --> SO[dimensions.load_songs]
    F --> A[dimensions.load_artists]
    F --> T[load_time]
    U --> Q[data_quality]
    SO --> Q
    A --> Q
    T --> Q
    Q --> E([end])
```

- Schedule: `@daily`, with catchup between 2018-11-01 and 2018-11-30, the date range covered by the sample log data. `max_active_runs=1`.
- `stage_events` reads the partition for the run's logical date (`log_data/YYYY/MM/YYYY-MM-DD-events.json`). `stage_songs` reloads the full song catalogue.

## Design Decisions

| Concern | Approach |
|---|---|
| Idempotency | Staging tables are truncated before `COPY`. The fact table has a deterministic hash key and skips keys already present. `users` is upserted by deleting the day's users before insert. `songs`, `artists` and `time` are rebuilt. |
| Authentication | `COPY` uses an IAM role. The original passed access keys inside the SQL text; that is removed. |
| SQL safety | Table and column names given to operators pass an identifier whitelist (`validation.safe_identifier`). |
| Data quality | Row-count and NULL checks per table, configured as data in the DAG file. |
| Structure | Operators and SQL live in an installable package (`src/music_pipeline`). The original custom plugin folder and SubDAGs are replaced by task groups. SubDAGs no longer exist in Airflow 3. |

## Project Structure

```
.
├── dags/music_warehouse_dag.py
├── src/music_pipeline/
│   ├── operators.py        # stage, create tables, load fact, load dimension, quality
│   ├── sql_queries.py
│   └── validation.py       # pure helpers, no Airflow import
├── sql/create_tables.sql
├── tests/
└── docs/
```

## Configuration

Copy `.env.example` and set values for your own environment. The Redshift connection is supplied as the `AIRFLOW_CONN_REDSHIFT` environment variable (or in the Airflow UI). Nothing sensitive is stored in the repository.

You need a reachable Redshift cluster, an IAM role attached to it with read access to the source bucket, and an Airflow 3.1 deployment with the `postgres` and `amazon` providers. A Redshift cluster can be provisioned with the companion project [redshift-music-warehouse](https://github.com/cedricnjam/redshift-music-warehouse) once it is published.

```bash
pip install -e ".[dev]" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt
```

Place `dags/` in the Airflow DAG folder and make `src/` importable (for example `pip install -e .` in the Airflow environment).

## Testing

```bash
pytest
ruff check .
```

Eleven unit tests cover identifier validation, `COPY` statement generation (IAM role only), quality helpers and idempotency guards in the SQL. They run without Airflow. `tests/test_dag_integrity.py` imports the DAG with Airflow's `DagBag` and checks its topology. It runs in CI, where Airflow is installed from the official constraints file, and is skipped locally if Airflow is absent. The pipeline has not been run against a real Redshift cluster and the DAG was not executed in a live Airflow instance while preparing this version.

## Changes from the Original Project

- Ported from Airflow 1.10 imports (`airflow.contrib`, `DummyOperator`, `apply_defaults`, SubDAGs) to Airflow 3 (`airflow.sdk`, provider packages, task groups).
- Added the missing `create_tables.sql` (the original read it from a workstation path) and fixed column-name inconsistencies between DDL and ELT SQL.
- Added staging truncation, IAM-role `COPY`, NULL and row-count checks, identifier validation, tests and CI.

## Limitations

- The source bucket is a public course bucket; use your own copy for anything lasting.
- Quality checks cover emptiness and NULLs only, not referential integrity or freshness.
- The original AWS CloudFormation and Livy setup notes are not included because they describe a third-party template with outdated AMIs and a default password.

## Credits and License

Derived from [san089/Udacity-Data-Engineering-Projects](https://github.com/san089/Udacity-Data-Engineering-Projects) by Sanchit Kumar (MIT License, 2020), based on a Udacity Data Engineering Nanodegree exercise. The original notice is preserved in [LICENSE](LICENSE).

## Maintainer

Cedric Njamen - [github.com/cedricnjam](https://github.com/cedricnjam) - cedric.njamen.pro@gmail.com

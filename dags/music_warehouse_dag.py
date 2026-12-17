"""Daily pipeline: S3 -> Redshift staging -> star schema -> data quality checks."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TaskGroup

from music_pipeline import sql_queries as q
from music_pipeline.operators import (
    CreateTablesOperator,
    DataQualityOperator,
    LoadDimensionOperator,
    LoadFactOperator,
    StageToRedshiftOperator,
)

S3_BUCKET = os.getenv("MUSIC_S3_BUCKET", "udacity-dend")
IAM_ROLE_ARN = os.getenv("REDSHIFT_IAM_ROLE_ARN", "arn:aws:iam::000000000000:role/placeholder")
REGION = os.getenv("MUSIC_S3_REGION", "us-west-2")
CONN_ID = "redshift"
SQL_DIR = Path(__file__).resolve().parents[1] / "sql"

default_args = {
    "owner": "cedricnjam",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="music_warehouse",
    description="Load song and event data from S3 into a Redshift star schema",
    default_args=default_args,
    start_date=datetime(2018, 11, 1),
    end_date=datetime(2018, 11, 30),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["redshift", "s3", "elt"],
) as dag:
    begin = EmptyOperator(task_id="begin")
    end = EmptyOperator(task_id="end")

    create_tables = CreateTablesOperator(
        task_id="create_tables", redshift_conn_id=CONN_ID, sql_file=str(SQL_DIR / "create_tables.sql")
    )

    with TaskGroup("staging") as staging:
        stage_events = StageToRedshiftOperator(
            task_id="stage_events",
            redshift_conn_id=CONN_ID,
            table="staging_events",
            s3_path=f"s3://{S3_BUCKET}/log_data/{{{{ logical_date.strftime('%Y/%m/%Y-%m-%d') }}}}-events.json",
            json_option=f"s3://{S3_BUCKET}/log_json_path.json",
            iam_role_arn=IAM_ROLE_ARN,
            region=REGION,
        )
        stage_songs = StageToRedshiftOperator(
            task_id="stage_songs",
            redshift_conn_id=CONN_ID,
            table="staging_songs",
            s3_path=f"s3://{S3_BUCKET}/song_data",
            json_option="auto",
            iam_role_arn=IAM_ROLE_ARN,
            region=REGION,
        )

    load_songplays = LoadFactOperator(task_id="load_songplays", redshift_conn_id=CONN_ID, sql=q.SONGPLAY_INSERT)

    with TaskGroup("dimensions") as dimensions:
        LoadDimensionOperator(
            task_id="load_users", redshift_conn_id=CONN_ID, table="users", sql=q.USER_INSERT,
            truncate=False, pre_sql=[q.USER_PRE_DELETE],
        )
        LoadDimensionOperator(task_id="load_songs", redshift_conn_id=CONN_ID, table="songs", sql=q.SONG_INSERT)
        LoadDimensionOperator(task_id="load_artists", redshift_conn_id=CONN_ID, table="artists", sql=q.ARTIST_INSERT)

    load_time = LoadDimensionOperator(task_id="load_time", redshift_conn_id=CONN_ID, table="time", sql=q.TIME_INSERT)

    quality = DataQualityOperator(
        task_id="data_quality",
        redshift_conn_id=CONN_ID,
        checks=[
            {"table": "songplays", "not_null": ["user_id", "start_time"]},
            {"table": "users", "not_null": ["user_id"]},
            {"table": "songs", "not_null": ["song_id"]},
            {"table": "artists", "not_null": ["artist_id"]},
            {"table": "time", "not_null": ["start_time"]},
        ],
    )

    begin >> create_tables >> staging >> load_songplays >> [dimensions, load_time] >> quality >> end

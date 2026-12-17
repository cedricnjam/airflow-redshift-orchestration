"""Operators for staging S3 data into Redshift, loading the star schema and checking quality."""

from __future__ import annotations

from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import BaseOperator

from .validation import build_copy_sql, check_no_nulls, check_row_count, safe_identifier


class StageToRedshiftOperator(BaseOperator):
    """TRUNCATE then COPY a staging table, so reruns of a date do not duplicate data."""

    template_fields = ("s3_path",)
    ui_color = "#358140"

    def __init__(self, *, redshift_conn_id: str, table: str, s3_path: str, json_option: str = "auto",
                 iam_role_arn: str, region: str | None = None, **kwargs):
        super().__init__(**kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = safe_identifier(table)
        self.s3_path = s3_path
        self.json_option = json_option
        self.iam_role_arn = iam_role_arn
        self.region = region

    def execute(self, context):
        hook = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        copy_sql = build_copy_sql(self.table, self.s3_path, self.json_option, self.iam_role_arn, self.region)
        self.log.info("Staging %s from %s", self.table, self.s3_path)
        hook.run([f"TRUNCATE TABLE {self.table};", copy_sql], autocommit=True)


class CreateTablesOperator(BaseOperator):
    """Run a DDL script (CREATE TABLE IF NOT EXISTS ...) from a file."""

    ui_color = "#358140"

    def __init__(self, *, redshift_conn_id: str, sql_file: str, **kwargs):
        super().__init__(**kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.sql_file = sql_file

    def execute(self, context):
        sql = Path(self.sql_file).read_text(encoding="utf-8")
        PostgresHook(postgres_conn_id=self.redshift_conn_id).run(sql, autocommit=True)


class LoadFactOperator(BaseOperator):
    """Append new fact rows; the SQL itself is responsible for skipping already-loaded rows."""

    ui_color = "#F98866"

    def __init__(self, *, redshift_conn_id: str, sql: str, **kwargs):
        super().__init__(**kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.sql = sql

    def execute(self, context):
        PostgresHook(postgres_conn_id=self.redshift_conn_id).run(self.sql, autocommit=True)


class LoadDimensionOperator(BaseOperator):
    """Load a dimension by truncate-insert (full rebuilds) or by running ``pre_sql`` first (upserts)."""

    ui_color = "#80BD9E"

    def __init__(self, *, redshift_conn_id: str, table: str, sql: str, truncate: bool = True,
                 pre_sql: list[str] | None = None, **kwargs):
        super().__init__(**kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = safe_identifier(table)
        self.sql = sql
        self.truncate = truncate
        self.pre_sql = pre_sql or []

    def execute(self, context):
        statements = ([f"TRUNCATE TABLE {self.table};"] if self.truncate else []) + self.pre_sql + [self.sql]
        PostgresHook(postgres_conn_id=self.redshift_conn_id).run(statements, autocommit=True)


class DataQualityOperator(BaseOperator):
    """Fail the task when a table is empty or a key column contains NULLs."""

    ui_color = "#89DA59"

    def __init__(self, *, redshift_conn_id: str, checks: list[dict], **kwargs):
        """``checks``: [{"table": "users", "not_null": ["user_id"], "min_rows": 1}, ...]"""
        super().__init__(**kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.checks = checks

    def execute(self, context):
        hook = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        for check in self.checks:
            table = safe_identifier(check["table"])
            count = hook.get_first(f"SELECT COUNT(*) FROM {table}")[0]
            check_row_count(table, count, check.get("min_rows", 1))
            for column in check.get("not_null", []):
                column = safe_identifier(column)
                nulls = hook.get_first(f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL")[0]
                check_no_nulls(table, column, nulls)
            self.log.info("Quality checks passed for %s (%d rows)", table, count)

"""Pure helpers with no Airflow dependency, so they can be unit tested anywhere."""

from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def safe_identifier(name: str) -> str:
    """Return ``name`` if it is a plain (optionally schema-qualified) SQL identifier."""
    if not _IDENTIFIER.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return name


def build_copy_sql(table: str, s3_path: str, json_option: str, iam_role_arn: str | None, region: str | None) -> str:
    """Build a Redshift COPY statement authenticated with an IAM role."""
    if not s3_path.startswith("s3://"):
        raise ValueError("s3_path must start with s3://")
    if not iam_role_arn:
        raise ValueError("iam_role_arn is required")
    parts = [
        f"COPY {safe_identifier(table)}",
        f"FROM '{s3_path}'",
        f"IAM_ROLE '{iam_role_arn}'",
        f"FORMAT AS JSON '{json_option}'",
    ]
    if region:
        parts.append(f"REGION '{region}'")
    return " ".join(parts) + ";"


def check_row_count(table: str, count: int, minimum: int = 1) -> None:
    if count < minimum:
        raise ValueError(f"Data quality check failed for {table}: {count} rows, expected at least {minimum}")


def check_no_nulls(table: str, column: str, null_count: int) -> None:
    if null_count:
        raise ValueError(f"Data quality check failed for {table}.{column}: {null_count} NULL values")

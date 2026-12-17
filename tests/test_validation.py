import pytest

from music_pipeline import sql_queries as q
from music_pipeline.validation import build_copy_sql, check_no_nulls, check_row_count, safe_identifier


@pytest.mark.parametrize("name", ["users", "public.users", "_t1"])
def test_safe_identifier_accepts_plain_names(name):
    assert safe_identifier(name) == name


@pytest.mark.parametrize("name", ["users; DROP TABLE x", "a b", "1abc", "a.b.c", ""])
def test_safe_identifier_rejects_injection(name):
    with pytest.raises(ValueError):
        safe_identifier(name)


def test_copy_uses_iam_role_not_keys():
    sql = build_copy_sql("staging_songs", "s3://b/song_data", "auto", "arn:aws:iam::1:role/r", "us-west-2")
    assert "IAM_ROLE" in sql and "ACCESS_KEY" not in sql and sql.endswith(";")
    assert "REGION 'us-west-2'" in sql


def test_copy_requires_s3_path_and_role():
    with pytest.raises(ValueError):
        build_copy_sql("t", "/local/path", "auto", "arn", None)
    with pytest.raises(ValueError):
        build_copy_sql("t", "s3://b/p", "auto", None, None)


def test_quality_checks_raise():
    check_row_count("t", 5)
    with pytest.raises(ValueError):
        check_row_count("t", 0)
    with pytest.raises(ValueError):
        check_no_nulls("t", "c", 2)


def test_fact_load_is_idempotent_and_users_are_upserted():
    assert "NOT IN (SELECT songplay_id FROM songplays)" in q.SONGPLAY_INSERT
    assert "DELETE FROM users" in q.USER_PRE_DELETE

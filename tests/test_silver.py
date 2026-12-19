"""Unit tests for Silver transformations; run in a PySpark/Databricks environment."""

from datetime import datetime
import pathlib
import sys

import pytest
from pyspark.sql import SparkSession

SRC_DIR = pathlib.Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC_DIR))
from silver import child_projection, dedup_latest, flatten_imdb_tomatoes, prepare_movies, split_valid


@pytest.fixture(scope="session")
def spark():
    session = SparkSession.builder.master("local[2]").appName("p4-silver-tests").config("spark.ui.enabled", "false").getOrCreate()
    yield session
    session.stop()


def fixture_df(spark):
    schema = ("_id STRING, title STRING, cast ARRAY<STRING>, genres ARRAY<STRING>, "
              "imdb STRUCT<id:BIGINT,rating:DOUBLE,votes:BIGINT>, "
              "tomatoes STRUCT<critic:STRUCT<meter:BIGINT,numReviews:BIGINT,rating:DOUBLE>, "
              "viewer:STRUCT<meter:BIGINT,numReviews:BIGINT,rating:DOUBLE>,fresh:BIGINT,rotten:BIGINT,boxOffice:STRING>, "
              "_source_id STRING, _ingestion_id STRING, _ingestion_timestamp TIMESTAMP, "
              "_source_path STRING, _load_type STRING, _ingestion_date STRING")
    dt = lambda value: datetime.strptime(value, "%Y-%m-%d %H:%M:%S") if value else None
    return spark.createDataFrame([
        ("m1", "new", ["Actor A", None], ["Drama", "Crime"], (11, 8.1, 100),
         ((90, 12, 8.2), (85, 500, 4.1), 3, 1, "$1"), "k1", "run2", dt("2026-12-18 10:00:00"), "p", "full", "2026-12-18"),
        ("m1", "old", ["Actor A"], ["Drama"], (11, 7.9, 90), None,
         "k1", "run1", dt("2026-12-17 10:00:00"), "p", "full", "2026-12-17"),
        ("m2", "nulls", [], None, None, None, "", "run2", dt("2026-12-18 10:00:00"), "p", "full", "2026-12-18"),
        ("m3", "missing", None, [], (12, None, None), None, None, "run2", None, "p", "full", "2026-12-18"),
        ("m4", "empty arrays", [], [], None, None, "k4", "run2", dt("2026-12-18 11:00:00"), "p", "full", "2026-12-18"),
        ("m5", "null arrays", None, None, None, None, "k5", "run2", dt("2026-12-18 12:00:00"), "p", "full", "2026-12-18"),
    ], schema)


def test_flatten_nested_fields_and_nulls(spark):
    result = flatten_imdb_tomatoes(fixture_df(spark))
    row = result.filter("_id = 'm1'").first()
    assert (row.imdb_id, row.imdb_rating, row.tomatoes_critic_meter) == (11, 8.1, 90)
    null_row = result.filter("_id = 'm2'").first()
    assert null_row.imdb_id is None and null_row.tomatoes_critic_meter is None
    assert "imdb" not in result.columns and "tomatoes" not in result.columns


def test_missing_nested_fields_are_tolerated(spark):
    df = spark.createDataFrame([("title",)], "title STRING")
    assert flatten_imdb_tomatoes(df).columns == ["title"]


def test_dedup_keeps_latest_per_source_id(spark):
    result = dedup_latest(fixture_df(spark))
    latest = result.filter("_source_id = 'k1'")
    assert latest.count() == 1 and latest.first().title == "new"


def test_invalid_keys_are_quarantined(spark):
    valid, invalid = split_valid(fixture_df(spark))
    assert valid.count() == 2 and invalid.count() == 2
    assert "_quarantine_reason" in invalid.columns


def test_prepare_movies_derives_key_from_mongo_id(spark):
    df = spark.createDataFrame([("mongo-id", "Title")], "_id STRING, title STRING")
    valid, invalid = prepare_movies(df)
    assert valid.first()["_source_id"] == "mongo-id" and invalid.count() == 0


def test_empty_dataframes_are_supported(spark):
    df = spark.createDataFrame([], "_source_id STRING, _ingestion_timestamp TIMESTAMP")
    valid, invalid = split_valid(df)
    assert dedup_latest(flatten_imdb_tomatoes(valid)).count() == 0
    assert invalid.count() == 0


def test_cast_and_genres_are_exploded_independently(spark):
    movies, _ = prepare_movies(fixture_df(spark))
    casts = child_projection(movies, "cast", "cast_value")
    genres = child_projection(movies, "genres", "genre_value")
    assert casts.count() == 4  # two elements plus outer-null rows for empty/null arrays
    assert genres.count() == 4  # two genres plus outer-null rows for empty/null arrays
    assert "genres" not in casts.columns and "cast" not in genres.columns


def test_missing_dedup_key_fails_explicitly(spark):
    df = spark.createDataFrame([("Title",)], "title STRING")
    with pytest.raises(ValueError, match="Missing deduplication key"):
        dedup_latest(df)


def test_missing_array_fails_explicitly(spark):
    df = spark.createDataFrame([("key",)], "_source_id STRING")
    with pytest.raises(ValueError, match="Missing array column"):
        child_projection(df, "cast", "cast_value")

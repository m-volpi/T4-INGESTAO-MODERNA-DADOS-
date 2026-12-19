"""Transformações da camada Silver para o schema Bronze efetivamente usado pelo grupo."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


IMDB_FIELDS = {
    "id": "imdb_id",
    "rating": "imdb_rating",
    "votes": "imdb_votes",
}
TOMATO_FIELDS = {
    "critic.meter": "tomatoes_critic_meter",
    "critic.rating": "tomatoes_critic_rating",
    "critic.numReviews": "tomatoes_critic_reviews",
    "viewer.meter": "tomatoes_viewer_meter",
    "viewer.rating": "tomatoes_viewer_rating",
    "viewer.numReviews": "tomatoes_viewer_reviews",
    "fresh": "tomatoes_fresh",
    "rotten": "tomatoes_rotten",
    "boxOffice": "tomatoes_box_office",
}
LINEAGE_COLUMNS = (
    "_source_id",
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date",
)


def _has_path(df: DataFrame, path: str) -> bool:
    """Return whether a dotted nested field exists in the DataFrame schema."""
    fields = {field.name: field.dataType for field in df.schema.fields}
    parts = path.split(".")
    current = None
    for index, part in enumerate(parts):
        if part not in fields:
            return False
        current = fields[part]
        if index < len(parts) - 1:
            if not hasattr(current, "fields"):
                return False
            fields = {field.name: field.dataType for field in current.fields}
    return True


def flatten_imdb_tomatoes(df: DataFrame) -> DataFrame:
    """Flatten available imdb/tomatoes fields; missing fields remain absent, nulls stay null."""
    result = df
    for nested, output in IMDB_FIELDS.items():
        path = f"imdb.{nested}"
        if _has_path(result, path):
            result = result.withColumn(output, F.col(path))
    for nested, output in TOMATO_FIELDS.items():
        path = f"tomatoes.{nested}"
        if _has_path(result, path):
            result = result.withColumn(output, F.col(path))
    drop_cols = [name for name in ("imdb", "tomatoes") if name in result.columns]
    return result.drop(*drop_cols)


def split_valid(df: DataFrame, key_col: str = "_source_id") -> tuple[DataFrame, DataFrame]:
    """Return valid rows and invalid-key rows separately; never silently discard malformed rows."""
    if key_col not in df.columns:
        invalid = df.withColumn("_quarantine_reason", F.lit("MISSING_SOURCE_ID_COLUMN"))
        return df.limit(0), invalid
    valid_expr = F.col(key_col).isNotNull() & (F.trim(F.col(key_col).cast("string")) != "")
    valid = df.filter(valid_expr)
    invalid = df.filter(~valid_expr).withColumn("_quarantine_reason", F.lit("NULL_OR_EMPTY_SOURCE_ID"))
    return valid, invalid


def dedup_latest(
    df: DataFrame,
    key_col: str = "_source_id",
    ts_col: str = "_ingestion_timestamp",
) -> DataFrame:
    """Keep the latest row per key; null timestamps sort last, ingestion id breaks ties."""
    if key_col not in df.columns:
        raise ValueError(f"Missing deduplication key column: {key_col}")
    order = [F.col(ts_col).desc_nulls_last()] if ts_col in df.columns else []
    if "_ingestion_id" in df.columns:
        order.append(F.col("_ingestion_id").desc_nulls_last())
    if not order:
        raise ValueError(f"Missing timestamp/tie-break columns for deterministic deduplication: {ts_col}")
    window = Window.partitionBy(key_col).orderBy(*order)
    return df.withColumn("_silver_row_number", F.row_number().over(window)).filter(
        F.col("_silver_row_number") == 1
    ).drop("_silver_row_number")


def explode_to_rows(df: DataFrame, array_col: str, value_name: str | None = None) -> DataFrame:
    """Explode one array independently; null/empty arrays yield one null child row."""
    if array_col not in df.columns:
        raise ValueError(f"Missing array column: {array_col}")
    output = value_name or f"{array_col}_value"
    return df.withColumn(output, F.explode_outer(F.col(array_col))).drop(array_col)


def prepare_movies(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split invalid keys; return flattened/deduplicated movies and quarantine records."""
    if "_source_id" not in df.columns:
        if "_id" not in df.columns:
            raise ValueError("Bronze movies requires _source_id or source _id")
        df = df.withColumn("_source_id", F.col("_id").cast("string"))
    valid, invalid = split_valid(df)
    return dedup_latest(flatten_imdb_tomatoes(valid)), invalid


def child_projection(df: DataFrame, array_col: str, value_name: str) -> DataFrame:
    """Select lineage/key columns and explode exactly one array (no cast × genres product)."""
    required = [column for column in ("_source_id", "_id", "title", *LINEAGE_COLUMNS) if column in df.columns]
    # Preserve order while removing repeated _source_id from LINEAGE_COLUMNS.
    required = list(dict.fromkeys(required))
    if array_col not in df.columns:
        raise ValueError(f"Missing array column: {array_col}")
    return explode_to_rows(df.select(*required, array_col), array_col, value_name)

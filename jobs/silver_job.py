"""Databricks job/notebook source to materialize the P4 Silver development tables.

This file is designed to run as a Databricks notebook source (uses `spark`, `dbutils`).
It reads Bronze only and writes only to the additive development schema silver_dev_p4.
"""

import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
SRC_DIR = os.path.join(REPO_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from silver import child_projection, prepare_movies


dbutils.widgets.text("catalog", "t4_ingestao_moderna", "Catalog")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze schema")
dbutils.widgets.text("silver_schema", "silver_dev_p4", "Development Silver schema")
CATALOG = dbutils.widgets.get("catalog").strip()
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema").strip()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema").strip()

if not all(value.replace("_", "").isalnum() for value in (CATALOG, BRONZE_SCHEMA, SILVER_SCHEMA)):
    raise ValueError("Catalog and schema widgets must contain only letters, digits, or underscores")
if SILVER_SCHEMA != "silver_dev_p4":
    raise ValueError("This development job may only write to the approved silver_dev_p4 schema")

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.movies"
SILVER_ROOT = f"{CATALOG}.{SILVER_SCHEMA}"
MOVIES_TABLE = f"{SILVER_ROOT}.movies"
CAST_TABLE = f"{SILVER_ROOT}.movies_cast"
GENRES_TABLE = f"{SILVER_ROOT}.movies_genres"
QUARANTINE_TABLE = f"{SILVER_ROOT}.quarantine_movies"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_ROOT}")
bronze = spark.table(BRONZE_TABLE)
movies, invalid = prepare_movies(bronze)
casts = child_projection(movies, "cast", "cast_value")
genres = child_projection(movies, "genres", "genre_value")

# Initial creation is additive. Later runs upsert by _source_id and retain latest lineage.
if not spark.catalog.tableExists(MOVIES_TABLE):
    writer = movies.write.format("delta").mode("errorifexists")
    if "_ingestion_date" in movies.columns:
        writer = writer.partitionBy("_ingestion_date")
    writer.saveAsTable(MOVIES_TABLE)
else:
    movies.createOrReplaceTempView("p4_silver_movies_source")
    DeltaTable.forName(spark, MOVIES_TABLE).alias("t").merge(
        movies.alias("s"), "t._source_id = s._source_id"
    ).whenMatchedUpdateAll(
        condition="s._ingestion_timestamp >= t._ingestion_timestamp"
    ).whenNotMatchedInsertAll().execute()

# Child tables are deterministic rebuilds isolated in the new P4 development schema.
for dataframe, table in ((casts, CAST_TABLE), (genres, GENRES_TABLE), (invalid, QUARANTINE_TABLE)):
    mode = "overwrite" if spark.catalog.tableExists(table) else "errorifexists"
    dataframe.write.format("delta").mode(mode).saveAsTable(table)

print(f"Bronze source: {BRONZE_TABLE}")
print(f"Silver movies rows: {spark.table(MOVIES_TABLE).count()}")
print(f"Silver cast rows: {spark.table(CAST_TABLE).count()}")
print(f"Silver genres rows: {spark.table(GENRES_TABLE).count()}")
print(f"Quarantined invalid rows: {spark.table(QUARANTINE_TABLE).count()}")

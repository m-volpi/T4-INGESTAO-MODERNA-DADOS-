
"""Carga da landing zone (JSON Lines gzip) para a camada Bronze (Delta Lake)."""

from __future__ import annotations

import logging
import os
from typing import Dict, Optional

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.utils import AnalysisException

from control import attach_lineage_columns, quarantine_invalid_records
from reconciliation import ReconciliationResult, reconcile_batch

logger = logging.getLogger(__name__)

LINEAGE_COLS = {
    "_ingestion_id",
    "_ingestion_timestamp",
    "_source_path",
    "_load_type",
    "_ingestion_date",
    "_quarantine_reason",
    "_rescued_data",
    "_record_hash",
}


class BronzeLoader:
    """Responsável por ler arquivos da landing, aplicar rastreabilidade e gravar na Bronze."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read_landing(self, landing_path: str) -> DataFrame:
        """Lê arquivos JSON Lines gzip em modo permissivo."""
        pattern = os.path.join(landing_path, "part-*.jsonl.gz")

        try:
            return (
                self.spark.read.format("json")
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", "_rescued_data")
                .option("inferSchema", "true")
                .load(pattern)
            )
        except AnalysisException as exc:
            msg = str(exc)
            if "PATH_NOT_FOUND" in msg or "does not exist" in msg:
                logger.info("Landing não encontrada ou vazia: %s", pattern)
                return self.spark.createDataFrame(
                    [],
                    StructType([
                        StructField("_empty", StringType(), True)
                    ]),
                )
            raise

    def _ensure_source_id(self, df: DataFrame) -> DataFrame:
        """Padroniza o identificador de origem como string."""
        if "_id" in df.columns:
            return df.withColumn("_source_id", F.col("_id").cast(StringType()))

        if "_source_id" in df.columns:
            return df.withColumn("_source_id", F.col("_source_id").cast(StringType()))

        return df.withColumn("_source_id", F.lit(None).cast(StringType()))

    def _attach_record_hash(self, df: DataFrame) -> DataFrame:
        """Calcula hash SHA-256 determinístico do conteúdo do registro."""
        business_cols = [
            c for c in sorted(df.columns)
            if c not in LINEAGE_COLS
        ]

        if not business_cols:
            return df.withColumn("_record_hash", F.lit(None).cast(StringType()))

        payload = F.to_json(
            F.struct(*[
                F.col(f"`{c.replace('`', '``')}`")
                for c in business_cols
            ])
        )

        return df.withColumn("_record_hash", F.sha2(payload, 256))

    def _merge_insert_only(self, valid_df: DataFrame, target_table: str) -> int:
        """Insere somente registros ainda inexistentes por ID e hash."""

        dedup_df = (
            valid_df
            .filter(
                F.col("_source_id").isNotNull()
                & F.col("_record_hash").isNotNull()
            )
            .dropDuplicates(["_source_id", "_record_hash"])
        )

        if dedup_df.isEmpty():
            return 0

        # Primeira carga: cria a tabela Delta.
        if not self.spark.catalog.tableExists(target_table):
            (
                dedup_df.write.format("delta")
                .mode("overwrite")
                .option("mergeSchema", "true")
                .partitionBy("_ingestion_date")
                .saveAsTable(target_table)
            )
            return dedup_df.count()

        # Verifica se a tabela existente possui as colunas necessárias.
        target_columns = set(self.spark.table(target_table).columns)
        required_columns = {"_source_id", "_record_hash"}

        missing_columns = required_columns - target_columns

        if missing_columns:
            raise ValueError(
                f"A tabela {target_table} não possui as colunas "
                f"necessárias para idempotência: {sorted(missing_columns)}. "
                "É necessária uma migração da tabela antes do MERGE."
            )

        before_count = self.spark.table(target_table).count()

        delta_table = DeltaTable.forName(self.spark, target_table)

        (
            delta_table.alias("target")
            .merge(
                dedup_df.alias("source"),
                """
                target._source_id = source._source_id
                AND target._record_hash = source._record_hash
                """,
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        after_count = self.spark.table(target_table).count()

        return max(after_count - before_count, 0)

    def load_to_bronze(
        self,
        landing_path: str,
        target_table: str,
        ingestion_id: str,
        source_path: str,
        load_type: str,
        ingestion_date: Optional[str] = None,
        quarantine_table: Optional[str] = None,
        max_divergence_pct: float = 0.0,
        max_null_key_pct: float = 0.0,
        fail_on_threshold: bool = False,
    ) -> Dict[str, object]:
        """Executa a carga idempotente da landing para a Bronze."""

        raw_df = self.read_landing(landing_path)

        if raw_df.isEmpty():
            logger.info(
                "%s: landing vazia em %s; nada a gravar.",
                target_table,
                landing_path,
            )
            return {
                "status": "SUCCESS",
                "qtd_lida_origem": 0,
                "qtd_gravada_destino": 0,
                "qtd_quarentena": 0,
                "skipped_idempotent": False,
                "reconciliation": None,
            }

        df_with_key = self._ensure_source_id(raw_df)

        df_lineage = attach_lineage_columns(
            df_with_key,
            ingestion_id=ingestion_id,
            source_path=source_path,
            load_type=load_type,
            ingestion_date=ingestion_date,
        )

        df_hashed = self._attach_record_hash(df_lineage)

        valid_df, quarantine_df = quarantine_invalid_records(
            df_hashed,
            key_col="_source_id",
            rescue_col="_rescued_data",
        )

        qtd_quarentena = 0

        if quarantine_table and not quarantine_df.isEmpty():
            qtd_quarentena = quarantine_df.count()

            (
                quarantine_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .partitionBy("_ingestion_date")
                .saveAsTable(quarantine_table)
            )

            logger.warning(
                "%s: %d registros enviados para quarentena (%s).",
                target_table,
                qtd_quarentena,
                quarantine_table,
            )

        qtd_inserida = self._merge_insert_only(valid_df, target_table)

        skipped = (
            qtd_inserida == 0
            and not valid_df.isEmpty()
        )

        if not self.spark.catalog.tableExists(target_table):
            logger.warning(
                "%s: tabela alvo não existe após a carga; "
                "pulando reconciliação.",
                target_table,
            )

            return {
                "status": "SUCCESS",
                "qtd_lida_origem": df_lineage.count(),
                "qtd_gravada_destino": qtd_inserida,
                "qtd_quarentena": qtd_quarentena,
                "skipped_idempotent": skipped,
                "reconciliation": None,
            }

        target_df = self.spark.table(target_table)

        rec: ReconciliationResult = reconcile_batch(
            source_df=df_lineage,
            target_df=target_df,
            ingestion_id=ingestion_id,
            key_col="_source_id",
            max_divergence_pct=max_divergence_pct,
            max_null_key_pct=max_null_key_pct,
            fail_on_threshold=fail_on_threshold,
        )

        return {
            "status": rec.status,
            "qtd_lida_origem": rec.qtd_origem,
            "qtd_gravada_destino": qtd_inserida,
            "qtd_quarentena": qtd_quarentena,
            "skipped_idempotent": skipped,
            "reconciliation": rec.to_dict(),
        }

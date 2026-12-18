"""Carga da landing zone (JSON Lines gzip) para a camada Bronze (Delta Lake)."""

from __future__ import annotations

import logging
import os
from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.utils import AnalysisException

from control import attach_lineage_columns, quarantine_invalid_records
from reconciliation import ReconciliationResult, reconcile_batch

logger = logging.getLogger(__name__)


class BronzeLoader:
    """Responsável por ler arquivos da landing, aplicar rastreabilidade e gravar na Bronze."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read_landing(self, landing_path: str) -> DataFrame:
        """Lê arquivos part-*.jsonl.gz em modo PERMISSIVE preservando dados malformados."""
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
                logger.info("Caminho de landing não encontrado ou vazio: %s", pattern)
                return self.spark.createDataFrame([], schema=None)
            raise

    def _ensure_source_id(self, df: DataFrame) -> DataFrame:
        """Garante a coluna _source_id padronizada como string a partir de _id."""
        if "_id" in df.columns:
            return df.withColumn("_source_id", F.col("_id").cast(StringType()))
        return df.withColumn("_source_id", F.lit(None).cast(StringType()))

    def _already_loaded(self, table_name: str, ingestion_id: str) -> bool:
        """Verifica se o lote identificado por _ingestion_id já foi gravado na tabela."""
        if not self.spark.catalog.tableExists(table_name):
            return False
        return (
            self.spark.table(table_name)
            .filter(F.col("_ingestion_id") == ingestion_id)
            .limit(1)
            .count()
            > 0
        )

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
        """Executa a carga de um lote da landing para a tabela Delta Bronze."""
        raw_df = self.read_landing(landing_path)
        if raw_df.isEmpty():
            logger.info("%s: landing vazia em %s; nada a gravar.", target_table, landing_path)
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

        valid_df, quarantine_df = quarantine_invalid_records(
            df_lineage,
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

        skipped = False
        if self._already_loaded(target_table, ingestion_id):
            logger.info(
                "%s: _ingestion_id=%s já gravado; pulando append (idempotência).",
                target_table,
                ingestion_id,
            )
            skipped = True
        else:
            (
                valid_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .partitionBy("_ingestion_date")
                .saveAsTable(target_table)
            )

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
            "qtd_gravada_destino": rec.qtd_destino_lote,
            "qtd_quarentena": qtd_quarentena,
            "skipped_idempotent": skipped,
            "reconciliation": rec.to_dict(),
        }
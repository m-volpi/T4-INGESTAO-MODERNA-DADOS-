# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "pymongo",
#   "pyyaml",
# ]
# ///
# MAGIC %pip install pymongo pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys
from datetime import datetime, timezone

# O notebook fica em jobs/; os módulos e a config ficam na raiz da Git folder.
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
SRC_DIR = os.path.join(REPO_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from config_loader import load_config
from control import generate_run_id, get_last_watermark, write_ingestion_log
from extractor import MongoExtractor

dbutils.widgets.text("collections", "", "Coleções (vazio = todas)")
dbutils.widgets.dropdown("modo_carga", "auto", ["auto", "full", "incremental"], "Modo")

ONLY = [c.strip() for c in dbutils.widgets.get("collections").split(",") if c.strip()] or None
MODO_CARGA = dbutils.widgets.get("modo_carga")

config = load_config(
    os.path.join(REPO_ROOT, "config", "pipeline_config.yaml"),
    os.path.join(REPO_ROOT, "config", "collections.json"),
    only=ONLY,
)
MONGO_URI = dbutils.secrets.get(config.source["secret_scope"], config.source["secret_key"])
CONTROL_TABLE = config.control_table()
RUN_ID = generate_run_id()

print(f"RUN_ID={RUN_ID} | modo={MODO_CARGA} | coleções={[c.name for c in config.collections]}")

# COMMAND ----------

# Um único laço para todas as coleções e um único MongoExtractor (um MongoClient,
# um pool de conexões) reaproveitado entre elas.
# write_ingestion_log ainda não tem campo de stage; esta célula é a etapa "extract".
falhas = []

with MongoExtractor(
    MONGO_URI,
    config.source["database"],
    config.source.get("client_options") or {},
    config.source.get("retry") or {},
) as extractor:
    for col in [c for c in config.collections if c.enabled]:
        start_time = datetime.now(timezone.utc)
        status, erro = "FAILED", None
        wm_ini = wm_final = None
        qtd_origem = qtd_gravada = None
        load_type = "full"

        try:
            incremental = col.watermark_field is not None and (
                MODO_CARGA == "incremental" or (MODO_CARGA == "auto" and col.load_type == "incremental")
            )
            if incremental:
                wm_ini = get_last_watermark(spark, col.name, CONTROL_TABLE)
                if wm_ini is None:
                    wm_ini = col.watermark_initial

            filtro = extractor.build_filter(
                col.watermark_field, wm_ini, col.watermark_type,
                include_missing=(wm_ini is None and col.include_missing_watermark_on_full),
            )
            load_type = "incremental" if wm_ini is not None else "full"

            qtd_origem = extractor.count_source(col.name, filtro)
            if qtd_origem == 0:
                qtd_gravada, wm_final = 0, wm_ini
                status = "SUCCESS"
                if load_type == "full" and not col.allow_empty:
                    print(f"[AVISO] {col.name}: carga full com 0 documentos na origem (allow_empty=false)")
            else:
                path = config.landing_path(col.name, RUN_ID)
                resultado = extractor.extract_to_landing(
                    col.name, path, filtro, col.projection(),
                    col.batch_size, col.records_per_file, col.watermark_field,
                )
                qtd_gravada = resultado["qtd_lida"]
                wm_final = resultado["watermark_final"]

                # PARTIAL e FAILED não avançam a watermark (get_last_watermark só lê
                # SUCCESS), então a coleção é relida a partir da última marca boa.
                faltando = max(0, qtd_origem - qtd_gravada)
                divergencia_pct = faltando / qtd_origem * 100 if qtd_origem else 0.0
                if divergencia_pct == 0:
                    status = "SUCCESS"
                else:
                    status = "PARTIAL" if divergencia_pct <= 1.0 else "FAILED"
                    # CONTROL_LOG_SCHEMA ainda não tem coluna para a divergência.
                    erro = f"divergencia_pct={divergencia_pct:.4f} (origem={qtd_origem}, gravados={qtd_gravada})"
                    if status == "FAILED":
                        falhas.append(col.name)

            print(f"[{status}] {col.name}: {load_type} | origem={qtd_origem} | gravados={qtd_gravada} | wm={wm_ini} -> {wm_final}"
                  + (f" | {erro}" if erro else ""))

        except Exception as exc:
            erro = f"{type(exc).__name__}: {exc}"[:2000]
            falhas.append(col.name)
            print(f"[FALHA] {col.name}: {erro}")

        finally:
            try:
                write_ingestion_log(
                    spark, RUN_ID, col.name, load_type, start_time, datetime.now(timezone.utc), status,
                    watermark_inicial=wm_ini, watermark_final=wm_final,
                    qtd_lida_origem=qtd_origem, qtd_gravada_destino=qtd_gravada,
                    mensagem_erro=erro, control_table=CONTROL_TABLE,
                )
            except Exception as log_exc:
                # Falha ao gravar o log não pode derrubar as demais coleções.
                falhas.append(f"{col.name} (log)")
                print(f"[FALHA LOG] {col.name}: {type(log_exc).__name__}: {log_exc}"[:2000])

# COMMAND ----------

from pyspark.sql import functions as F

display(
    spark.table(CONTROL_TABLE)
    .filter(F.col("_ingestion_id") == RUN_ID)
    .orderBy("start_time")
)

# Depois do resumo, a execução termina com erro se alguma coleção falhou,
# para o Job aparecer como falho em vez de "verde" com coleções FAILED.
if falhas:
    raise RuntimeError(f"Coleções com falha na execução {RUN_ID}: {falhas}")

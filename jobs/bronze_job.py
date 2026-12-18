import os
import sys
from datetime import datetime, timezone

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), ".."))
SRC_DIR = os.path.join(REPO_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from config_loader import load_config
from control import generate_run_id, write_ingestion_log
from loader import BronzeLoader

dbutils.widgets.text("collections", "", "Colecoes (vazio = todas)")
dbutils.widgets.text("source_run_id", "", "Run ID da extracao (vazio = ultimo)")
dbutils.widgets.text("modo_carga", "full", "Modo de carga (full | incremental)")

ONLY = [c.strip() for c in dbutils.widgets.get("collections").split(",") if c.strip()] or None
SOURCE_RUN_ID = dbutils.widgets.get("source_run_id").strip() or None
MODO_CARGA = dbutils.widgets.get("modo_carga").strip() or "full"

config = load_config(
    os.path.join(REPO_ROOT, "config", "pipeline_config.yaml"),
    os.path.join(REPO_ROOT, "config", "collections.json"),
    only=ONLY,
)

CATALOG = config.destination["catalog"]
BRONZE_SCHEMA = config.destination["bronze_schema"]
CONTROL_TABLE = config.control_table()
BRONZE_RUN_ID = generate_run_id()

print(
    f"BRONZE_RUN_ID={BRONZE_RUN_ID} | source_run_id={SOURCE_RUN_ID} | "
    f"colecoes={[c.name for c in config.collections]}"
)


def resolve_landing_dir(collection_name: str, explicit_run_id: str | None) -> str | None:
    """Localiza o diretório da landing correspondente à coleção e ao run_id."""
    sample_path = config.landing_path(collection_name, "placeholder")
    base_col_dir = os.path.dirname(sample_path)

    if explicit_run_id:
        candidate = os.path.join(base_col_dir, explicit_run_id)
        return candidate if os.path.isdir(candidate) else None

    if not os.path.isdir(base_col_dir):
        return None

    run_dirs = [
        os.path.join(base_col_dir, name)
        for name in os.listdir(base_col_dir)
        if os.path.isdir(os.path.join(base_col_dir, name))
    ]
    if not run_dirs:
        return None

    run_dirs.sort(key=lambda p: os.path.getmtime(p), reverse=True)
    return run_dirs[0]


loader = BronzeLoader(spark)
falhas = []

for col in [c for c in config.collections if c.enabled]:
    start_time = datetime.now(timezone.utc)
    status = "FAILED"
    erro = None
    qtd_origem = 0
    qtd_gravada = 0
    target_table = f"{CATALOG}.{BRONZE_SCHEMA}.{col.name}"
    quarantine_table = f"{CATALOG}.{BRONZE_SCHEMA}.quarantine_{col.name}"

    try:
        landing_dir = resolve_landing_dir(col.name, SOURCE_RUN_ID)
        if not landing_dir:
            status = "SUCCESS"
            print(f"[{status}] {col.name}: nenhum diretorio de landing encontrado; nada a gravar.")
        else:
            res = loader.load_to_bronze(
                landing_path=landing_dir,
                target_table=target_table,
                ingestion_id=BRONZE_RUN_ID,
                source_path=landing_dir,
                load_type=MODO_CARGA,
                quarantine_table=quarantine_table,
            )
            status = str(res["status"])
            qtd_origem = int(res["qtd_lida_origem"])
            qtd_gravada = int(res["qtd_gravada_destino"])
            if status == "FAILED":
                falhas.append(col.name)
                erro = str(res.get("reconciliation"))

            print(
                f"[{status}] {col.name} -> {target_table} | "
                f"origem={qtd_origem} | gravados={qtd_gravada} | quarentena={res['qtd_quarentena']}"
            )

    except Exception as exc:
        erro = f"{type(exc).__name__}: {exc}"[:2000]
        falhas.append(col.name)
        print(f"[FALHA] {col.name}: {erro}")

    finally:
        try:
            write_ingestion_log(
                spark=spark,
                ingestion_id=BRONZE_RUN_ID,
                collection=f"bronze_{col.name}",
                load_type=MODO_CARGA,
                start_time=start_time,
                end_time=datetime.now(timezone.utc),
                status=status,
                qtd_lida_origem=qtd_origem,
                qtd_gravada_destino=qtd_gravada,
                mensagem_erro=erro,
                control_table=CONTROL_TABLE,
            )
        except Exception as log_exc:
            falhas.append(f"{col.name} (log)")
            print(f"[FALHA LOG] {col.name}: {type(log_exc).__name__}: {log_exc}"[:2000])

if falhas:
    raise RuntimeError(f"Falhas na carga Bronze ({BRONZE_RUN_ID}): {falhas}")
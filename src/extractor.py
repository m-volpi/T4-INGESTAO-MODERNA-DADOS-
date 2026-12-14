"""Extração MongoDB -> JSON Lines (gzip) num Volume do Unity Catalog.

Lê uma coleção em fatias e grava cada fatia como um arquivo
`part-NNNNN.jsonl.gz` no diretório de landing. Só a fatia corrente fica em
memória. A string de conexão chega por parâmetro (vinda do secret scope no
notebook chamador); este módulo não conhece credenciais.
"""

from __future__ import annotations

import functools
import gzip
import json
import logging
import os
import random
import time
from datetime import date, datetime
from itertools import islice

from bson import ObjectId
from bson.decimal128 import Decimal128
from pymongo import ASCENDING, MongoClient
from pymongo.errors import AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError

logger = logging.getLogger(__name__)

# Técnica 3 — por que só estas três: são falhas transitórias (queda de conexão,
# timeout de rede, primário indisponível) que costumam se resolver sozinhas.
# Erro de query, de permissão ou de lógica não melhora tentando de novo; re-tentar
# só atrasaria a falha e esconderia o bug, então essas exceções propagam.
RETRYABLE_ERRORS = (AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError)

_RETRY_KEYS = ("max_attempts", "initial_backoff", "multiplier", "max_backoff", "jitter")


def with_retry(max_attempts=5, initial_backoff=1.0, multiplier=2.0, max_backoff=30.0, jitter=True):
    """Decorator de backoff exponencial para chamadas de rede.

    Espera initial_backoff, depois multiplica por `multiplier` a cada falha, até
    `max_backoff`. Com jitter, a espera é sorteada entre 0 e esse teto (full
    jitter), para várias execuções não baterem no servidor ao mesmo tempo.
    Se o primeiro argumento (self) tiver `_retry_config`, esses valores
    sobrescrevem os defaults — é assim que o `retry_config` do __init__ chega aqui.
    """
    defaults = {
        "max_attempts": max_attempts,
        "initial_backoff": initial_backoff,
        "multiplier": multiplier,
        "max_backoff": max_backoff,
        "jitter": jitter,
    }

    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            cfg = dict(defaults)
            if args:
                cfg.update(getattr(args[0], "_retry_config", None) or {})

            attempt = 1
            backoff = cfg["initial_backoff"]
            while True:
                try:
                    return func(*args, **kwargs)
                except RETRYABLE_ERRORS as exc:
                    if attempt >= cfg["max_attempts"]:
                        logger.error("%s falhou após %d tentativas: %r", func.__name__, attempt, exc)
                        raise
                    wait = min(backoff, cfg["max_backoff"])
                    if cfg["jitter"]:
                        wait = random.uniform(0, wait)
                    logger.warning(
                        "%s: tentativa %d/%d falhou (%r); nova tentativa em %.2fs",
                        func.__name__, attempt, cfg["max_attempts"], exc, wait,
                    )
                    time.sleep(wait)
                    backoff *= cfg["multiplier"]
                    attempt += 1

        return wrapper

    return decorator


def bson_encoder(o):
    """`default=` do json.dumps para os tipos BSON que o JSON não conhece."""
    if isinstance(o, ObjectId):
        return str(o)
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    if isinstance(o, Decimal128):
        return str(o)
    if isinstance(o, bytes):
        return o.hex()
    raise TypeError(f"Tipo não serializável para JSON: {type(o).__name__}")


def _get_path(doc, dotted_field):
    """Valor de um campo, aceitando caminho com ponto (ex.: 'tomatoes.lastUpdated')."""
    value = doc
    for part in dotted_field.split("."):
        if not isinstance(value, dict) or part not in value:
            return None
        value = value[part]
    return value


def _greater(current, candidate):
    """Maior entre dois valores de watermark; tipos diferentes comparam como texto."""
    if current is None:
        return candidate
    try:
        return candidate if candidate > current else current
    except TypeError:
        return candidate if _wm_to_str(candidate) > _wm_to_str(current) else current


def _wm_to_str(value):
    return value.isoformat() if isinstance(value, (datetime, date)) else str(value)


def _watermark_from_filter(filtro, watermark_field):
    """Recupera o watermark de entrada a partir do filtro gerado por build_filter.

    Serve para devolver `watermark_final` igual ao de entrada quando não há
    documentos novos, sem mudar a assinatura de extract_to_landing.
    """
    if not watermark_field or not filtro:
        return None
    candidates = [filtro] + list(filtro.get("$or", []))
    for cond in candidates:
        spec = cond.get(watermark_field)
        if isinstance(spec, dict) and "$gt" in spec:
            return _wm_to_str(spec["$gt"])
    return None


def _validate_projection(projection):
    # Técnica 5 — por que só exclusão: a landing/bronze tem de ser fiel à origem.
    # Projeção por inclusão descartaria em silêncio qualquer campo novo que
    # aparecer na fonte; por exclusão, só sai o que foi retirado de propósito.
    if projection is None:
        return
    if not isinstance(projection, dict):
        raise ValueError("projection deve ser um dict de exclusão ({'campo': 0}) ou None")
    for field, flag in projection.items():
        if flag not in (0, False):
            raise ValueError(f"projection por inclusão não é permitida (campo '{field}')")
        if field == "_id":
            raise ValueError("_id não pode ser excluído: é a chave da origem e o ponto de retomada")


class MongoExtractor:
    """Extrator de coleções do MongoDB para arquivos JSON Lines gzip."""

    def __init__(self, uri: str, database: str, client_options: dict, retry_config: dict):
        if not uri:
            raise ValueError("uri vazia")
        unknown = set(retry_config or {}) - set(_RETRY_KEYS)
        if unknown:
            raise ValueError(f"Chaves desconhecidas em retry_config: {sorted(unknown)}")
        self._retry_config = dict(retry_config or {})

        # Técnica 2 — por que um único client: o MongoClient mantém um pool de
        # conexões thread-safe. Reaproveitá-lo nas 6 coleções evita refazer
        # handshake TCP/TLS e autenticação a cada coleção. A criação é preguiçosa:
        # nenhuma conexão é aberta aqui, só na primeira operação.
        self._client = MongoClient(uri, **(client_options or {}))
        self._db = self._client[database]

    # ------------------------------------------------------------------ filtro

    def build_filter(self, watermark_field, watermark_value, watermark_type, include_missing=False) -> dict:
        """Filtro incremental `{campo: {"$gt": valor}}`.

        Sem campo (ou sem valor, na primeira carga) devolve `{}`: full load.
        `include_missing=True` também traz documentos sem o campo — note que
        esses voltam em toda execução, porque não têm como avançar a marca.
        """
        if watermark_field is None or watermark_value in (None, ""):
            return {}

        if watermark_type == "isodate":
            # Campo ISODate precisa de datetime no filtro. Uma string aqui não dá
            # erro: o Mongo compara tipos BSON diferentes e devolve zero documentos.
            if isinstance(watermark_value, datetime):
                value = watermark_value
            else:
                value = datetime.fromisoformat(str(watermark_value).replace("Z", "+00:00"))
        elif watermark_type == "string":
            value = str(watermark_value)  # comparação lexicográfica
        else:
            raise ValueError(f"watermark_type inválido: {watermark_type!r} (use 'isodate' ou 'string')")

        cond = {watermark_field: {"$gt": value}}
        if include_missing:
            return {"$or": [cond, {watermark_field: {"$exists": False}}]}
        return cond

    # ------------------------------------------------------------------- rede

    @with_retry()
    def count_source(self, collection: str, filtro: dict) -> int:
        """Total na origem com o mesmo filtro da extração (base da reconciliação)."""
        return self._db[collection].count_documents(filtro or {})

    def _open_cursor(self, collection, filtro, projection, batch_size, after_id=None):
        """Cursor ordenado por _id; `after_id` retoma depois do último documento gravado."""
        query = filtro or {}
        if after_id is not None:
            resume = {"_id": {"$gt": after_id}}
            query = {"$and": [query, resume]} if query else resume
        return (
            self._db[collection]
            .find(query, projection, batch_size=batch_size)
            .sort("_id", ASCENDING)
        )

    @with_retry()
    def _fetch_chunk(self, state, size):
        """Lê a próxima fatia do cursor; em falha de rede, reabre o cursor e re-tenta.

        O cursor reaberto começa depois do último _id já entregue, então a
        fatia que falhou no meio é relida inteira — sem perder nem duplicar.
        """
        try:
            # Técnica 1 — por que islice: consome só `size` documentos do cursor.
            # A coleção nunca é materializada; o pymongo busca os lotes de
            # `batch_size` sob demanda e só a fatia corrente fica em RAM.
            return list(islice(state["cursor"], size))
        except RETRYABLE_ERRORS:
            state["cursor"].close()
            state["cursor"] = self._open_cursor(*state["args"], after_id=state["last_id"])
            raise

    def iter_chunks(self, collection, filtro, projection, batch_size, records_per_file):
        """Gera listas de até `records_per_file` documentos, em ordem de _id."""
        if batch_size <= 0 or records_per_file <= 0:
            raise ValueError("batch_size e records_per_file devem ser positivos")
        _validate_projection(projection)

        args = (collection, filtro, projection, batch_size)
        state = {"args": args, "last_id": None, "cursor": self._open_cursor(*args)}
        try:
            while True:
                chunk = self._fetch_chunk(state, records_per_file)
                if not chunk:
                    return
                state["last_id"] = chunk[-1]["_id"]
                yield chunk
                if len(chunk) < records_per_file:
                    return
        finally:
            state["cursor"].close()

    # ---------------------------------------------------------------- escrita

    def extract_to_landing(self, collection, landing_path, filtro, projection,
                           batch_size, records_per_file, watermark_field) -> dict:
        """Grava a coleção em `<landing_path>/part-NNNNN.jsonl.gz`.

        Retorna {"qtd_lida", "qtd_arquivos", "watermark_final"}. Sem documentos,
        não escreve nada e devolve o watermark de entrada.
        """
        if watermark_field and projection and watermark_field.split(".")[0] in projection:
            raise ValueError(
                f"campo de watermark '{watermark_field}' não pode estar na projection: "
                "sem ele a marca nunca avança e a carga incremental vira full silenciosa"
            )
        if os.path.isdir(landing_path) and any(
            name.startswith("part-") and name.endswith(".jsonl.gz") for name in os.listdir(landing_path)
        ):
            raise FileExistsError(f"{landing_path} já tem arquivos part-*; use um diretório novo por execução")

        watermark_inicial = _watermark_from_filter(filtro, watermark_field)
        max_watermark = None
        qtd_lida = 0
        qtd_arquivos = 0

        for chunk in self.iter_chunks(collection, filtro, projection, batch_size, records_per_file):
            if qtd_arquivos == 0:
                os.makedirs(landing_path, exist_ok=True)
            qtd_arquivos += 1
            path = os.path.join(landing_path, f"part-{qtd_arquivos:05d}.jsonl.gz")

            with gzip.open(path, "wt", encoding="utf-8") as fh:
                for doc in chunk:
                    fh.write(json.dumps(doc, default=bson_encoder, ensure_ascii=False))
                    fh.write("\n")
                    # Watermark no mesmo laço da escrita: sem segunda passada no cursor.
                    if watermark_field:
                        value = _get_path(doc, watermark_field)
                        if value is not None:
                            max_watermark = _greater(max_watermark, value)

            qtd_lida += len(chunk)
            logger.info("%s: %s gravado (%d docs, total %d)", collection, path, len(chunk), qtd_lida)

        watermark_final = _wm_to_str(max_watermark) if max_watermark is not None else watermark_inicial
        return {"qtd_lida": qtd_lida, "qtd_arquivos": qtd_arquivos, "watermark_final": watermark_final}

    # -------------------------------------------------------------- ciclo de vida

    def close(self):
        self._client.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

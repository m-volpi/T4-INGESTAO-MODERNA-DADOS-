"""Carrega a configuração do pipeline (YAML) e das coleções (JSON).

Nenhuma credencial passa por aqui: o YAML só diz ONDE está o secret
(scope/key); a URI é lida com dbutils.secrets no notebook chamador.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, fields
from typing import Optional

import yaml

_LOAD_TYPES = ("full", "incremental")
_WATERMARK_TYPES = ("isodate", "string")
_DESTINATION_KEYS = ("catalog", "landing_schema", "landing_volume", "bronze_schema", "control_table")


@dataclass
class CollectionConfig:
    name: str
    enabled: bool = True
    load_type: str = "full"
    watermark_field: Optional[str] = None
    watermark_type: Optional[str] = None
    watermark_initial: Optional[str] = None
    projection_exclude: list[str] = field(default_factory=list)
    batch_size: int = 5000
    records_per_file: int = 10000
    allow_empty: bool = False
    include_missing_watermark_on_full: bool = False

    def __post_init__(self):
        if self.load_type not in _LOAD_TYPES:
            raise ValueError(f"{self.name}: load_type inválido {self.load_type!r} (use {_LOAD_TYPES})")
        if self.load_type == "incremental" and not self.watermark_field:
            raise ValueError(f"{self.name}: carga incremental exige watermark_field")
        if self.watermark_field and self.watermark_type not in _WATERMARK_TYPES:
            raise ValueError(f"{self.name}: watermark_type deve ser um de {_WATERMARK_TYPES}")
        if self.watermark_field and self.watermark_field.split(".")[0] in self.projection_exclude:
            raise ValueError(f"{self.name}: watermark_field não pode estar em projection_exclude")
        if "_id" in self.projection_exclude:
            raise ValueError(f"{self.name}: _id não pode ser excluído da projection")
        if self.batch_size <= 0 or self.records_per_file <= 0:
            raise ValueError(f"{self.name}: batch_size e records_per_file devem ser positivos")

    def projection(self) -> Optional[dict]:
        """Projeção por exclusão para o MongoDB, ou None se não há o que excluir."""
        if not self.projection_exclude:
            return None
        return {campo: 0 for campo in self.projection_exclude}


@dataclass
class PipelineConfig:
    source: dict
    destination: dict
    collections: list[CollectionConfig]

    def landing_path(self, collection: str, run_id: str) -> str:
        d = self.destination
        return f"/Volumes/{d['catalog']}/{d['landing_schema']}/{d['landing_volume']}/{collection}/{run_id}"

    def control_table(self) -> str:
        d = self.destination
        return f"{d['catalog']}.{d['bronze_schema']}.{d['control_table']}"

    def get_collection(self, name: str) -> CollectionConfig:
        for col in self.collections:
            if col.name == name:
                return col
        raise KeyError(f"Coleção não configurada: {name}")


def load_config(config_path: str, collections_path: str, only: Optional[list[str]] = None) -> PipelineConfig:
    """Lê o YAML do pipeline e o JSON de coleções e devolve um PipelineConfig.

    Cada item de `collections` é mesclado sobre `defaults` (o item vence).
    `only`, se preenchida, restringe às coleções com esses nomes.
    """
    with open(config_path, encoding="utf-8") as fh:
        raw_cfg = yaml.safe_load(fh) or {}
    with open(collections_path, encoding="utf-8") as fh:
        raw_cols = json.load(fh)

    source = raw_cfg.get("source") or {}
    destination = raw_cfg.get("destination") or {}
    missing = [k for k in _DESTINATION_KEYS if not destination.get(k)]
    if missing:
        raise ValueError(f"destination sem as chaves: {missing}")
    if not source.get("database"):
        raise ValueError("source.database não configurado")

    defaults = raw_cols.get("defaults") or {}
    known = {f.name for f in fields(CollectionConfig)}
    collections = []
    for item in raw_cols.get("collections") or []:
        merged = {**defaults, **item}
        unknown = set(merged) - known
        if unknown:
            raise ValueError(f"Chaves desconhecidas na coleção {item.get('name')!r}: {sorted(unknown)}")
        collections.append(CollectionConfig(**merged))

    names = [c.name for c in collections]
    duplicated = {n for n in names if names.count(n) > 1}
    if duplicated:
        raise ValueError(f"Coleções duplicadas no JSON: {sorted(duplicated)}")

    if only:
        wanted = [n.strip() for n in only if n and n.strip()]
        unknown = set(wanted) - set(names)
        if unknown:
            raise ValueError(f"Coleções pedidas e não configuradas: {sorted(unknown)}")
        collections = [c for c in collections if c.name in wanted]

    return PipelineConfig(source=source, destination=destination, collections=collections)

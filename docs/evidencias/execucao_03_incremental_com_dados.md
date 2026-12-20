# Evidência 3 — Carga incremental com dados novos

**Data:** 19/12/2026 · **Coleção:** `comments`
**RUN_ID extração:** `ed6aedb2…`

Três documentos foram inseridos na origem após a watermark corrente. A execução
deve capturar apenas esses três e não duplicar os anteriores.

## Inserção na origem

Documentos marcados com `name = "GRUPO_T4_EVIDENCIA"`, para distingui-los dos
registros de outras turmas — o MongoDB é compartilhado.

```python
docs = [{"name": "GRUPO_T4_EVIDENCIA",
         "email": "grupo_t4@evidencia.local",
         "text": f"Documento de evidencia {i} do grupo T4",
         "date": datetime.now(timezone.utc)}
        for i in range(1, 4)]
db.comments.insert_many(docs)
```

Inseridos às **21:06:24 UTC**. IDs: `6b26f1d0c9104a1951a3b1b9`, `…ba`, `…bb`.

## `control_ingestion_log` — extração

| collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | duracao_seg | status |
|---|---|---|---|---|---|---|---|
| comments | incremental | 2026-12-18T21:25:20.149 | **2026-12-19T21:06:24.101** | **3** | 3 | 1.39 | SUCCESS |

## `control_ingestion_log` — Bronze

| collection | qtd_gravada_destino | status |
|---|---|---|
| bronze_comments | 3 | SUCCESS |

## Verificação de não duplicação

```sql
SELECT COUNT(*) FROM t4_ingestao_moderna.bronze.comments;
-- 50333

SELECT COUNT(DISTINCT _source_id) FROM t4_ingestao_moderna.bronze.comments;
-- 50333

SELECT COUNT(*) FROM t4_ingestao_moderna.bronze.comments
WHERE name = 'GRUPO_T4_EVIDENCIA';
-- 3
```

| Verificação | Resultado |
|---|---|
| Bronze antes (evidência 1) | 50.330 |
| Lidos nesta execução | 3 |
| Bronze depois | **50.333** |
| `COUNT(DISTINCT _source_id)` | **50.333** — igual ao total, nenhuma chave repetida |
| Documentos do grupo | 3 |

## Leitura

- `qtd_lida_origem = 3`: apenas os documentos posteriores à watermark foram
  lidos, não os 50.330 anteriores.
- `watermark_final` avançou de `2026-12-18T21:25:20.149` para
  `2026-12-19T21:06:24.101`, a data do documento mais recente do lote.
- O total da Bronze cresceu exatamente o número de registros lidos, e
  `COUNT(DISTINCT _source_id)` coincide com `COUNT(*)`: os registros anteriores
  não foram duplicados.

> Ressalva de escopo: a ausência de duplicação decorre de cada execução gravar
> em um diretório próprio da landing e nenhum deles ter sido reprocessado. A
> gravação na Bronze é `append`, sem `MERGE` por chave — reprocessar a mesma
> pasta duplicaria os registros. Ver a seção de limitações conhecidas no README.

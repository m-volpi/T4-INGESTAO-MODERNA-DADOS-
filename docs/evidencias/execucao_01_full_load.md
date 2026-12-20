# Evidência 1 — Carga full inicial

**Data:** 18/12/2026 · **Catálogo:** `t4_ingestao_moderna`
**RUN_ID extração:** `84712525-b419-4020-827d-14f336f27c68`
**RUN_ID Bronze:** `e7de653a-5ac2-428c-9e9d-bae57368566f`

Primeira carga após reconstrução do schema `bronze`. As 6 coleções foram
processadas pelo mesmo código, parametrizado por `config/collections.json`.

## `control_ingestion_log` — etapa de extração

```sql
SELECT collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, duracao_seg, status
FROM t4_ingestao_moderna.bronze.control_ingestion_log
ORDER BY start_time;
```

| collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | duracao_seg | status |
|---|---|---|---|---|---|---|---|
| movies | full | null | 2015-09-17 17:31:50.663 | 23539 | 23539 | 6.87 | SUCCESS |
| comments | full | null | 2026-12-18T21:25:20.149 | 50330 | 50330 | 3.64 | SUCCESS |
| users | full | null | null | 185 | 185 | 0.30 | SUCCESS |
| theaters | full | null | null | 1564 | 1564 | 0.45 | SUCCESS |
| sessions | full | null | null | 1 | 1 | 0.26 | SUCCESS |
| embedded_movies | full | null | null | 1500 | 1500 | 0.69 | SUCCESS |

## `control_ingestion_log` — etapa Bronze

| collection | qtd_lida_origem | qtd_gravada_destino | duracao_seg | status |
|---|---|---|---|---|
| bronze_movies | 0 | 0 | 7.99 | **FAILED** |
| bronze_movies | 23539 | 23539 | 7.84 | SUCCESS |
| bronze_comments | 50330 | 50330 | 6.54 | SUCCESS |
| bronze_users | 185 | 185 | 5.78 | SUCCESS |
| bronze_theaters | 1564 | 1564 | — | SUCCESS |
| bronze_sessions | 1 | 1 | — | SUCCESS |
| bronze_embedded_movies | 1500 | 1500 | — | SUCCESS |

> A linha `FAILED` corresponde a uma execução interrompida manualmente antes da
> gravação. Foi mantida de propósito: demonstra que o log de controle registra
> falhas, e não apenas execuções bem-sucedidas (R5).

## Contagens na Bronze

| tabela | registros |
|---|---|
| `bronze.movies` | 23.539 |
| `bronze.comments` | 50.330 |
| `bronze.users` | 185 |
| `bronze.theaters` | 1.564 |
| `bronze.sessions` | 1 |
| `bronze.embedded_movies` | 1.500 |

Nenhum registro foi enviado para quarentena.

## Observações

- `movies` e `comments` aparecem como `full` por serem a primeira carga: sem
  marca anterior, o filtro da origem é vazio e a carga é de fato completa. A
  coluna registra o que ocorreu na execução, não o que está configurado.
- `sessions` possui um único documento e foi processada sem erro, exercitando o
  caminho de coleção mínima previsto na configuração (`allow_empty`).
- Os volumes de `movies` e `embedded_movies` divergem da referência do
  enunciado. A análise está no README, seção de limitações conhecidas.

# Evidência 2 — Carga incremental sem novidades

**Data:** 18/12/2026 · **Coleção:** `comments`

Segunda execução da coleção incremental, sem alteração na origem entre as duas.
Comprova que a watermark persistiu entre execuções.

## `control_ingestion_log`

| collection | load_type | watermark_inicial | watermark_final | qtd_lida_origem | qtd_gravada_destino | duracao_seg | status |
|---|---|---|---|---|---|---|---|
| comments | **incremental** | 2026-12-18T21:25:20.149 | 2026-12-18T21:25:20.149 | **0** | 0 | 0.78 | **SUCCESS** |

## Leitura

- `load_type` passou de `full` (evidência 1) para `incremental`: a marca gravada
  pela execução anterior foi recuperada do próprio `control_ingestion_log`.
- `watermark_inicial` é idêntica à `watermark_final` da evidência 1.
- `qtd_lida_origem = 0`: o filtro `$gt` foi aplicado **na origem**, de modo que
  nenhum documento trafegou. A execução levou 0,78 s, contra 3,64 s da carga
  completa dos mesmos 50.330 documentos.
- `watermark_final` não retrocedeu nem avançou, por não haver registro novo.
- Nenhum arquivo foi gravado na landing e o `bronze_job` não foi executado, por
  não haver dado novo a carregar.

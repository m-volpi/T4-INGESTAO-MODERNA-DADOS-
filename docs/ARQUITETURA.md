# Arquitetura — Ingestão moderna `sample_mflix`

Este diagrama descreve o fluxo verificado nos notebooks e no schema observado em 19/12/2026. Silver é uma camada aditiva de desenvolvimento criada pela P4; `silver_dev_p4` não é ainda o nome final de produção.

```mermaid
flowchart LR
  M[(MongoDB Atlas\nsample_mflix)] -->|extractor parametrizado\nfull/incremental + watermark| L[(Unity Catalog Volume\nlanding.mflix\nJSONL gzip por coleção/run)]
  L -->|bronze_job\nSpark JSON PERMISSIVE\ninferSchema| B[(Delta Bronze\nbronze.movies/comments/users/\ntheaters/sessions/embedded_movies)]
  B -->|Silver P4\nvalidar chave → dedup → flatten| S[(Delta Silver dev\nsilver_dev_p4.movies)]
  S --> C[(Silver filha\nmovies_cast)]
  S --> G[(Silver filha\nmovies_genres)]
  B -->|rastreabilidade| Q[(bronze.control_ingestion_log)]
  S -. métricas .-> O[Dashboard AI/BI\nproposta; não criado]
  W[Lakeflow Job Silver\nproposta; não criado] -. orquestra .-> S
```

## Ingestão e Bronze

- Catálogo observado: `t4_ingestao_moderna`; schemas `landing` e `bronze`.
- Landing: Volume `t4_ingestao_moderna.landing.mflix`, subdiretórios por coleção e execução.
- O loader lê JSONL gzip via Spark com modo `PERMISSIVE` e `inferSchema`, materializando colunas de negócio/structs/arrays diretamente, sem coluna documento bruto `VARIANT`.
- Bronze Delta inclui `_source_id` e metadados `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date`. Não há `_record_hash` no schema observado.
- P2/P3 confirmaram que essa estrutura permanece; Silver se adapta à Bronze atual. A Bronze é somente leitura para a P4.
- Controle em `t4_ingestao_moderna.bronze.control_ingestion_log`, com status, quantidades, watermarks e tempos.

## Silver P4 — desenvolvimento

Origem `t4_ingestao_moderna.bronze.movies`; destino observado e materializado `t4_ingestao_moderna.silver_dev_p4`:

| Tabela | Granularidade |
|---|---|
| `movies` | Uma linha por `_source_id`; imdb/tomatoes achatados; arrays originais preservados; metadados de linhagem preservados |
| `movies_cast` | Uma linha por filme/elemento de elenco; `explode_outer` separado |
| `movies_genres` | Uma linha por filme/gênero; `explode_outer` separado |
| `quarantine_movies` | Linhas sem `_source_id` válido; contabilizadas e mantidas à parte |

O job em `jobs/silver_job.py` escreve apenas no schema de desenvolvimento `silver_dev_p4`: primeira criação aditiva, `MERGE` por `_source_id` para `movies` nas execuções seguintes e rebuild determinístico das tabelas filhas/quarentena. O schema/nome de produção final ainda deve ser acordado pelo grupo.

## Observabilidade e orquestração

As agregações de control log foram inspecionadas no notebook. Um dashboard AI/BI e um Lakeflow Job dedicado à Silver ainda não foram criados; são propostas de bônus sujeitas a alinhamento com P3/grupo para evitar duplicidade e estabelecer owner, compute e gatilho. Não existe evidência de job agendado no inventário do workspace informado pelo Genie Code.

## Resultados e limitações

Resultados medidos no workspace em 19/12/2026 estão em [evidencias/RELATORIO_P4_GENIE_CODE.md](./evidencias/RELATORIO_P4_GENIE_CODE.md). A evidência incremental com registros novos continua pendente de inserção autorizada de dados na fonte. Os resultados do notebook são específicos daquela execução/workspace e não substituem revalidação após futuras alterações.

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

As agregações do control log foram inspecionadas em notebook e um dashboard AI/BI sobre a tabela foi publicado pela frente P3. Não há Lakeflow Job agendado dedicado à Silver: a orquestração permanece manual, por execução dos notebooks na ordem documentada no README.

## Resultados e limitações

As três execuções obrigatórias estão registradas em [evidencias/](./evidencias/): [carga full inicial](./evidencias/execucao_01_full_load.md), [incremental sem novidades](./evidencias/execucao_02_incremental_sem_novidades.md) e [incremental com dados novos](./evidencias/execucao_03_incremental_com_dados.md). Os números são específicos daquelas execuções e do estado da origem em 18–19/12/2026; a origem é compartilhada e recebe inserções de outras turmas, portanto novas execuções podem apresentar contagens diferentes.

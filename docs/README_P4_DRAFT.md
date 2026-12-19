# Draft de conteúdo P4 para integrar ao README principal

> O README principal é compartilhado e pertence à P3 segundo `docs/TAREFAS.md`. Este draft está pronto para revisão/integração; resultados são os observados no Databricks em 19/12/2026.

## Camada Silver

A Silver de filmes foi construída sobre o schema inferido e achatado efetivamente usado pela Bronze, conforme decisão confirmada por P2/P3. A implementação não exige remodelagem Bronze para `VARIANT` nem `_record_hash`. A Bronze permanece somente leitura.

No desenvolvimento, o catálogo `t4_ingestao_moderna` contém o schema `silver_dev_p4` com quatro tabelas:

- `movies`: granularidade 1 linha por `_source_id`; flatten de `imdb` e `tomatoes`; arrays preservados; metadados de linhagem preservados.
- `movies_cast` e `movies_genres`: dimensões filhas explodidas separadamente, evitando produto cartesiano entre os arrays.
- `quarantine_movies`: chaves `_source_id` inválidas separadas, sem descarte silencioso.

A escrita da tabela principal usa `MERGE` idempotente por `_source_id`, atualizando quando `_ingestion_timestamp` de origem é mais recente ou igual; tabelas filhas são reconstruídas deterministicamente. O destino é de desenvolvimento e não deve ser confundido com o nome final de produção.

Em 19/12/2026 foram reportados 23.539 filmes, 91.346 linhas de cast, 49.897 gêneros e zero linhas de quarentena. O rerun manteve as mesmas contagens. Os testes de transformação reportaram 11 PASS e 0 FAIL em Python 3.12/PySpark serverless. Ver [relatório P4](./evidencias/RELATORIO_P4_GENIE_CODE.md) e [arquitetura](./ARQUITETURA.md).

## Evidências de ingestão

O control log reportou carga full de seis coleções e incremental sem novidades (`qtd_lida_origem=0`, `SUCCESS`). A execução incremental com novos registros ainda requer inserção autorizada de dados novos no MongoDB; não afirmar as três evidências completas até ela ser coletada.

## Limitações

- Schema Silver final de produção e eventual Lakeflow Job precisam de alinhamento com o grupo.
- Dashboard AI/BI não foi criado; as agregações de observabilidade foram avaliadas no notebook.
- Incremental com novidades segue pendente de ação na fonte de dados.

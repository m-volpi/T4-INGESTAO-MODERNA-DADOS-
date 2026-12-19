# Plano e status de execução — P4 (Silver, testes e documentação)

Atualizado a partir do notebook Genie Code anexado pelo usuário (execução reportada em 19/12/2026) e dos artefatos portados para este branch. As métricas Databricks são reproduzidas do output persistido no notebook e não foram reexecutadas localmente.

## Decisão de P2/P3

P2/P3 confirmaram que a estrutura atual da Bronze e a organização do projeto Databricks serão mantidas. A P4 deve adaptar Silver ao schema efetivo; não deve exigir remodelagem para `VARIANT` ou `_record_hash`. A Bronze observada é inferida/achatada pelo loader, possui `_source_id` e colunas de linhagem. O destino Silver materializado neste trabalho é de desenvolvimento; o nome de produção continua a ser decidido pelo grupo.

## Escopo e resultado por entregável

| Entregável | Resultado/status | Artefato ou evidência |
|---|---|---|
| Transformações Silver | Portadas: flatten de `imdb`/`tomatoes`, split de chaves, dedup pelo mais recente, explode individual de arrays | `src/silver.py` |
| Job Silver | Portado como job Databricks somente para schema aditivo `silver_dev_p4` | `jobs/silver_job.py` |
| Tabelas Silver | Materializadas em `t4_ingestao_moderna.silver_dev_p4`: `movies`, `movies_cast`, `movies_genres`, `quarantine_movies` | Notebook Genie Code + [relatório](./evidencias/RELATORIO_P4_GENIE_CODE.md) |
| Testes | Genie Code reporta 11/11 PASS em compute serverless. Portados testes pytest; **arquivo versionado ainda não foi executado localmente** | `tests/test_silver.py` |
| Arquitetura | Atualizada com fluxo observado e distinção entre implementado/proposto | `docs/ARQUITETURA.md` |
| README | Conteúdo P4 preparado em draft; integração é feita com P3 por ser arquivo compartilhado | `docs/README_P4_DRAFT.md` |
| Evidências de ingestão | Full e incremental sem novidades encontrados no control log; incremental com novidades ausente | `docs/evidencias/RELATORIO_P4_GENIE_CODE.md` |
| Observabilidade (+3) | Agregações do control log executadas; dashboard AI/BI não criado | Proposta no notebook Genie Code |
| Orquestração (+4) | Proposta de Lakeflow job; não criado para evitar duplicidade/alteração de recurso compartilhado | Alinhar com P3/grupo |
| Contribuições | Sem nome/matrícula/autoria individual inventados | Preencher `CONTRIBUICOES.md` com dados reais |

## Resultados Databricks reportados

- Runtime: Python 3.12 / PySpark, compute serverless.
- Testes: 11 PASS, 0 FAIL; cobriram flatten, structs nulos, arrays cast/genres, elementos nulos, dedup, linhagem, entrada vazia, chave ausente/vazia, timestamp nulo e fluxo integrado.
- Bronze movies: 23.539 linhas, 23.539 `_source_id` distintos, zero chaves nulas/vazias.
- Silver: `movies` 23.539 linhas; `movies_cast` 91.346; `movies_genres` 49.897; quarentena 0.
- Distribuição da principal: cast nulo/vazio/preenchido = 390/0/23.149; genres = 116/0/23.423.
- Rerun da Silver: `IDEMPOTENTE=True`; contagens inalteradas; Bronze somente leitura.

## Evidências do control log

| Cenário | Execução | Resultado | Status |
|---|---|---|---|
| Full inicial — 6 coleções | `ea84a336-be2f-4f23-b00b-c1ba4b449357` | movies 23.539; comments 50.323; users 185; theaters 1.564; sessions 1; embedded_movies 1.500; todas SUCCESS | Registrado |
| Incremental sem novidades — comments | `48dbe24b-dd03-4d47-b8f2-55883b14cabf`; `e331c78d-1243-4a3e-affc-8ecc46e9dce9` | lidos/gravados 0/0; SUCCESS | Registrado |
| Incremental com novidades | — | Nenhuma execução com `qtd_lida_origem > 0` nos 16 registros lidos | Pendente |

**Dependência para fechar a evidência:** inserção autorizada de documentos com data posterior à watermark no Mongo Atlas e execução coordenada P1/P2. Não foi inventada nem simulada.

## Testes portados ainda a executar

`tests/test_silver.py` cobre flatten e nulos, ausência de structs, deduplicação, quarentena, derivação de `_source_id` de `_id`, DataFrame vazio, explode separado de cast/genres e erros explícitos quando faltam chave/array. A execução local não ocorreu porque este ambiente não é o compute Databricks do notebook e não foi solicitado instalar/configurar PySpark; os 11 PASS citados acima são os resultados do notebook Genie Code, não deste arquivo pytest recém-portado.

## Pendências e próximos passos

1. Executar `tests/test_silver.py` num ambiente PySpark compatível e corrigir incompatibilidades do módulo/job com o runtime do projeto.
2. Revisar `jobs/silver_job.py` com P2/P3; schema `silver_dev_p4` foi criado no workspace, mas schema final de produção ainda não foi definido.
3. Coordenar com P1/P2 a carga incremental com dados novos para produzir a terceira evidência obrigatória.
4. Alinhar com P3 a integração de `docs/README_P4_DRAFT.md` e decidir se dashboard e Lakeflow Job serão criados ou se as propostas bastam.
5. Completar autoria/matrícula e histórico real em `CONTRIBUICOES.md`.

## Contexto de organização

As instruções do grupo atribuem à P4 testes, README (compartilhado sob titularidade P3), arquitetura, evidências e job Silver; o trabalho selecionou também bônus de Silver/testes/observabilidade/orquestração. O dashboard e a orquestração continuam decisões coordenadas com P3/grupo.

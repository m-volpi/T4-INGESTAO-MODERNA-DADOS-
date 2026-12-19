# Relatório de execução P4 — Databricks Genie Code

**Data reportada:** 19/12/2026 · **Runtime:** Python 3.12 / PySpark serverless. Resultados transcritos do notebook anexado com outputs; não foram reexecutados nesta estação.

## Testes e transformação

11 testes passaram e 0 falharam: structs aninhados nulos; flatten/fidelidade e prefixos; arrays cast/genres nulos/vazios/preenchidos e elemento nulo; deduplicação pela versão mais recente; preservação de metadados; entrada vazia; chaves nulas/vazias sem descarte; timestamp nulo; fluxo integrado.

## Silver materializada em desenvolvimento

| Tabela | Linhas | `_source_id` distintos | Duplicadas da chave | Nulas/vazias | Escrita |
|---|---:|---:|---:|---:|---|
| `t4_ingestao_moderna.silver_dev_p4.movies` | 23.539 | 23.539 | 0 | 0 | criação inicial / MERGE por `_source_id` |
| `...movies_cast` | 91.346 | 23.539 | 67.807 ocorrências além da primeira por filme | n/a | overwrite determinístico |
| `...movies_genres` | 49.897 | 23.539 | 26.358 ocorrências além da primeira por filme | n/a | overwrite determinístico |
| `...quarantine_movies` | 0 | n/a | n/a | n/a | overwrite determinístico |

Bronze `movies`: 23.539 linhas; 23.539 válidas; zero inválidas/quarentena. Distribuição na principal: `cast` nulo/vazio/preenchido 390/0/23.149; `genres` 116/0/23.423. A tabela principal mantém uma linha por filme; a contagem distinta das tabelas filhas refere-se a filmes que aparecem ao menos uma vez.

Rerun: os totais das quatro tabelas permaneceram iguais e o notebook reportou `IDEMPOTENTE=True`. Bronze foi consultada somente para leitura.

## Evidências de ingestão no control log

| Cenário | ID(s) observados | Resultado reportado | Situação |
|---|---|---|---|
| Full inicial, seis coleções | `ea84a336-be2f-4f23-b00b-c1ba4b449357` | movies 23.539; comments 50.323; users 185; theaters 1.564; sessions 1; embedded_movies 1.500 — todos SUCCESS | Registrado |
| Incremental sem novidades (`comments`) | `48dbe24b-dd03-4d47-b8f2-55883b14cabf`; `e331c78d-1243-4a3e-affc-8ecc46e9dce9` | leitura/gravação 0/0; SUCCESS (0,92s / 0,83s) | Registrado |
| Incremental com novidades | — | Não havia execução com `qtd_lida_origem > 0` nos 16 registros consultados | Pendente |

Para completar o último cenário, o relatório do Genie Code pede inserção autorizada de novos documentos na fonte Mongo e execução incremental coordenada por P1/P2. Não criar ou afirmar essa evidência até ela existir.

## Bônus e pendências

- Silver (+4): implementada e materializada no schema de desenvolvimento; rerun validado.
- Testes (+3): 11/11 reportados PASS.
- Observabilidade (+3): consultas agregadas de control log executadas; dashboard AI/BI não criado, pendente de alinhamento.
- Orquestração (+4): especificação proposta; Lakeflow Job não criado para evitar duplicação/alteração de recurso compartilhado.
- Evidência incremental com novidades: dependência de alteração humana/autorizada da fonte Mongo.

**Origem da evidência:** notebook `GENIE_CODE_P4_EXECUCAO.ipynb` fornecido pelo usuário. IDs/valores são reprodução da saída salva nele, não consulta independente feita localmente.

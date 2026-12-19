# Briefing para Databricks Genie Code — atividades P4

> **Objetivo:** anexar este briefing ao Genie Code no workspace Databricks do grupo. O Genie Code deve inspecionar o workspace, realizar as atividades P4 que sejam viáveis com os recursos e dependências já disponíveis e devolver resultados reproduzíveis para que sejam documentados posteriormente no projeto Git.

## Contexto do trabalho

Trabalho final de Engenharia de Dados: ingestão do banco MongoDB Atlas `sample_mflix` para Databricks, com Landing, Bronze Delta, controle/rastreabilidade, qualidade e, como bônus, camada Silver e testes.

A divisão do grupo atribui à **P4 — Silver, testes e documentação**:

- testes automatizados;
- implementação do job Silver (`jobs/silver_job.py` no projeto Git);
- validações das transformações;
- resultados/evidências reais de execução para posterior registro no Git;
- fornecer conteúdo técnico para README e diagrama de arquitetura, em alinhamento com a pessoa P3, responsável pelos arquivos compartilhados.

O P4 não deve assumir que a ingestão ou a Bronze já existem. Primeiro descubra o estado real do workspace.

## Regras e limites

1. **Não exponha nem copie credenciais** para saída, notebook, log, arquivo, captura ou resposta. Não imprima valores de secrets, tokens, connection strings, e-mails/PII ou conteúdo sensível. Use os mecanismos de secrets já configurados. Se faltarem, relate o bloqueio; não solicite que o usuário cole segredos no chat.
2. **Não altere o repositório Git, branches, PRs ou arquivos locais.** A implementação final e a documentação no Git serão feitas depois. Não faça commit nem push.
3. Não sobrescreva tabelas, apague dados ou altere pipelines/jobs existentes sem autorização explícita. Para experimentos, prefira schemas/tabelas de desenvolvimento claramente identificados e operações não destrutivas. Antes de qualquer ação que possa escrever em dados compartilhados, explique o alvo e peça confirmação.
4. Não invente contagens, resultados, schemas, nomes de tabela, paths, execuções ou capturas. Separe claramente “observado”, “executado” e “proposto”.
5. Preserve os dados brutos da Bronze; a transformação e normalização pertencem à Silver.
6. Siga as decisões do grupo já acordadas: Databricks Free Edition; fluxo Mongo → Landing (JSONL em Volume) → Autoloader → Bronze Delta; documento bruto como `VARIANT` + JSON; flatten somente na Silver; idempotência Bronze por `MERGE` insert-only em `(_source_id, _record_hash)`; watermark no `control_ingestion_log`; limiar de divergência: 0% `SUCCESS`, até 1% `PARTIAL`, acima de 1% `FAILED`.
7. Se um requisito depender de P1/P2/P3, continue com tarefas independentes e liste o bloqueio exato, sem simular sucesso.

## Etapa 1 — inventário e pré-requisitos

Inspecione o workspace e reporte, sem revelar valores sensíveis:

- catálogo/schema acessíveis e existência do Volume de Landing;
- nomes completos das tabelas Bronze e da tabela `control_ingestion_log`;
- existência das seis coleções (`movies`, `comments`, `users`, `theaters`, `sessions`, `embedded_movies`) na Bronze;
- colunas e tipos das tabelas, especialmente `_source_id`, `_record_hash`, `_ingestion_id`, `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date` e o campo que contém o documento bruto (`VARIANT`/JSON);
- existência de notebooks, jobs, workflows, checkpoints, configurações e resultados recentes relevantes;
- se o schema/contrato de P3 está disponível e quais são os nomes efetivos das colunas;
- se há acesso suficiente para executar transformações de desenvolvimento e testes sem credenciais expostas.

Para cada item, informe `encontrado`, `ausente`, `sem acesso` ou `não verificável`, com o nome do objeto/path (sem dados secretos) e evidência observável. Não deduza que um objeto existe apenas pelo documento do projeto.

## Etapa 2 — tarefas P4 independentes

Execute o que for viável sem depender de Bronze ou da fonte Mongo:

1. Identifique contratos e transformações já publicados que possam ser testados; registre nome e assinatura das funções/notebooks e requisitos de runtime.
2. Proponha ou implemente, em notebook/artefato de desenvolvimento do Databricks (sem alterar o Git), funções de transformação isoláveis para Silver. Prefira transformações determinísticas e testáveis.
3. Prepare testes automatizados unitários de lógica pura disponível. Inclua casos para:
   - documento com campos aninhados e valores ausentes/nulos;
   - arrays `cast` e `genres` vazios, nulos ou preenchidos;
   - flatten de `imdb` e `tomatoes` mantendo colunas identificáveis;
   - deduplicação por `_source_id` e seleção de registro mais recente;
   - preservação de `_source_id` e metadados de linhagem relevantes;
   - entrada vazia, tipos inesperados e registros malformados, sem descarte silencioso.
4. Registre testes executados, comando/forma de execução, runtime, resultado por caso e falhas. Se não for possível executar, devolva os testes/código como rascunho e explique a dependência faltante.

Não escolha nem escreva nomes finais de colunas de entrada até confirmar o schema efetivo publicado por P3. Se ele estiver ausente, crie uma proposta claramente marcada como provisória e peça integração posterior.

## Etapa 3 — Silver, somente se a Bronze estiver pronta

Se a Bronze estiver implementada, acessível e houver contrato suficiente:

- confirme a tabela fonte de `movies` (e outras coleções apenas se houver especificação aprovada);
- implemente a transformação como camada Silver separada, preservando a Bronze;
- para `movies`, considere o bônus solicitado: achatamento de `imdb`/`tomatoes`, normalização/explode de `cast` e `genres`, deduplicação por `_source_id` e seleção do registro mais recente;
- descreva a granularidade e chave da tabela resultante. Explodir ambos os arrays simultaneamente pode criar multiplicação cartesiana; escolha uma modelagem justificável (por exemplo, tabelas Silver separadas para elenco e gêneros, ou arrays preservados) e informe a decisão;
- preserve uma ligação inequívoca com `_source_id` e, quando aplicável, os metadados de ingestão;
- trate `null`, arrays vazios e registros com estrutura diferente de forma explícita;
- prefira escrita idempotente e tabela/schema de desenvolvimento. Não sobrescreva objetos compartilhados nem execute operação destrutiva;
- valide contagem de entrada/saída, unicidade da chave definida, nulos da chave, duplicatas remanescentes, exemplos de schema e distribuição de arrays. Não retorne linhas contendo dados pessoais ou campos sensíveis.

Se a Bronze não existir, estiver vazia por falta de ingestão ou faltar `_source_id`/campo bruto/contrato, não crie uma Silver fictícia: faça as tarefas unitárias independentes e informe exatamente o que falta e quem (P1, P2 ou P3) precisa fornecer.

## Etapa 4 — evidências de ingestão e execução

As evidências finais exigidas pelo professor são três execuções reais da pipeline:

1. carga full inicial: seis coleções processadas e contagens compatíveis;
2. incremental sem novidades: `qtd_lida_origem = 0`, `status = SUCCESS`;
3. incremental com dados novos: somente novos registros lidos e nenhum registro antigo duplicado.

Verifique se já existem resultados reais no `control_ingestion_log`. Se existirem, reporte somente colunas necessárias (`_ingestion_id`, collection, load_type, watermark, quantidades, tempos e status), com valores sensíveis removidos quando necessário. Se não existirem, não fabrique execuções nem insira dados no Mongo por conta própria. Informe se é seguro e possível executar cada cenário e quais autorizações/preparações são necessárias. Capturas/saídas devem omitir credenciais e PII.

## Retorno obrigatório ao solicitante

Ao final, devolva uma resposta organizada nestas seções:

### A. Estado encontrado

Tabela de objetos/requisitos com status, nome/path verificado e observação.

### B. Trabalho realizado

Para cada notebook, job, função, teste, transformação ou consulta executada: localização no Databricks, objetivo, parâmetros não sensíveis e resultado.

### C. Resultados numéricos e validações

Inclua contagens, schemas, métricas de qualidade e resultados dos testes realmente observados. Diga explicitamente `não executado` quando aplicável.

### D. Evidências para registrar depois no Git

Forneça saídas de consulta sanitizadas ou instruções de captura para salvar depois em `docs/evidencias/`. Para cada uma, indique o cenário que comprova e a execução/ID correspondente. Não anexe evidência simulada.

### E. Contrato para implementação no repositório

Liste nomes/tipos exatos de colunas, regras de transformação, granularidade/chaves Silver, comportamento de arrays/nulos, nomes de tabelas e runtime/limitações relevantes, distinguindo confirmados de provisórios. Esses dados serão usados para criar `jobs/silver_job.py`, `tests/` e atualizar `docs/ARQUITETURA.md`/README no Git.

### F. Bloqueios e próximos passos por frente

Liste cada bloqueio com o objeto/contrato faltante e atribua a frente provável: P1 (extração/landing), P2 (loader/Bronze), P3 (schemas/configuração/controle/dashboard) ou P4 (Silver/testes/documentação). Informe o que depende de confirmação humana.

**Não encerre com uma afirmação genérica de sucesso.** O objetivo é retornar achados verificáveis e material concreto para integração posterior no repositório Git `m-volpi/T4-INGESTAO-MODERNA-DADOS`, branch local `p4_tests_silver`.

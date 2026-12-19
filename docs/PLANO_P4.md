# Plano de trabalho — P4 (Silver, testes e documentação)

Este documento cruza a divisão de tarefas do grupo, o enunciado do professor e o estado atual do repositório na branch `p4_tests_silver`. “Pode fazer agora” significa que a atividade pode avançar sem depender de execução Databricks ou de código ainda não entregue pelas outras frentes; não significa que todas as dependências locais já existam.

## Atualização após resultados do Genie Code — 19/12/2026

Foi analisado o notebook `P4 Silver dev — transformações e testes unitários (mflix).ipynb`, executado no Databricks com compute serverless. Os resultados abaixo são evidência reportada pelo output salvo no notebook; o notebook não foi executado novamente nesta máquina.

### Atividades P4 já realizadas no Databricks

- Desenvolvidas funções Spark provisórias, puras e determinísticas: `flatten_imdb_tomatoes`, `dedup_latest`, `explode_to_rows` e `split_valid`.
- Executados **11 testes unitários: 11 PASS, 0 FAIL**. Abrangem flatten e nulos aninhados, arrays `cast`/`genres` vazios, nulos e preenchidos, elemento nulo em array, deduplicação pelo `_source_id` mais recente, linhagem, entrada vazia, chaves ausentes/vazias e fluxo integrado.
- Inspecionada em modo somente leitura a tabela `t4_ingestao_moderna.bronze.movies`: 23.539 linhas; 23.539 chaves `_source_id` distintas; zero chaves nulas/vazias; zero registros encaminhados à saída de inválidos/quarentena; após dedup + flatten permaneceram 23.539 linhas.
- Medidas expansões in-memory independentes: `cast` gerou 91.346 linhas e `genres` 49.897. Na saída deduplicada, `cast`: 390 nulos, 0 arrays vazios, 23.149 preenchidos; `genres`: 116 nulos, 0 vazios, 23.423 preenchidos.
- Nenhuma tabela foi escrita; **a Silver não foi materializada**.

### Decisão provisória e incompatibilidade que bloqueia a materialização

O notebook observou que a Bronze real já está achatada por `inferSchema` no loader e não contém `_record_hash` nem campo bruto `VARIANT`, divergindo da decisão registrada em `docs/TAREFAS.md` (documento bruto como `VARIANT` + JSON e idempotência por `(_source_id`, `_record_hash)`). O contrato formal da P3 também não foi publicado. Portanto, os nomes/transformações do notebook são provisórios e não devem ser tratados como contrato final sem alinhamento com P2/P3.

Proposta do notebook para evitar produto cartesiano ao explodir os dois arrays: `silver.movies` 1:1 por filme, com arrays preservados, e tabelas filhas `silver.movies_cast` e `silver.movies_genres`. Esta proposta ainda requer aprovação/alinhamento com o grupo.

### Próximas integrações no Git

1. Portar as funções e os testes do notebook para módulos versionados (`src/` e `tests/`) mantendo fixtures sintéticas e sem credenciais; o notebook anexado continua sendo a evidência de execução Databricks.
2. Solicitar a P3 o contrato de colunas oficial e discutir com P2 a divergência do schema Bronze antes de fixar o job Silver.
3. Após acordo, implementar `jobs/silver_job.py` de forma idempotente, em destino de desenvolvimento aprovado, e validar a estratégia de chave/seleção de registro.
4. Ainda não existem evidências das três execuções completas de ingestão exigidas (full, incremental sem novidades, incremental com novidades). Os números deste notebook são validação in-memory da Bronze já existente, não substituem essas evidências.
5. Atualizar o diagrama e documentação final somente após confirmar o contrato e a arquitetura real com P1/P2/P3. O README permanece sob titularidade P3, conforme regras do grupo.

## Escopo sob responsabilidade da P4

Conforme `docs/TAREFAS.md`, a missão da P4 é demonstrar que a pipeline funciona e explicar suas escolhas. Entregáveis atribuídos:

- `tests/`: testes automatizados, incluindo transformações e, quando disponíveis, geração de hash/watermark.
- `README.md`: arquitetura, justificativas técnicas, instruções de execução e limitações.
- `docs/ARQUITETURA.md`: diagrama e descrição coerentes com a implementação real.
- `docs/evidencias/`: evidências das execuções obrigatórias.
- `jobs/silver_job.py`: camada Silver; bônus do trabalho propõe normalizar `movies`, explodindo `cast`/`genres`, achatando `imdb`/`tomatoes`, deduplicando por `_source_id` e selecionando o registro mais recente.
- `CONTRIBUICOES.md`: registrar contribuições e histórico individual antes da entrega; o preenchimento é colaborativo e os dados pessoais devem ser fornecidos pelos próprios membros.

O enunciado também lista três bônus relacionados: Silver (+4), testes automatizados (+3), observabilidade (+3) e orquestração (+4). A divisão P4 cita Silver e testes; dashboard/observabilidade é explicitamente entrega P3. A orquestração não está atribuída com clareza à P4, então alinhar com o grupo antes de assumir essa responsabilidade.

## O que é possível fazer agora

Estado do checkout Git observado antes da integração dos resultados do Genie Code:

- Existem o enunciado (`trabalho_final_ingestao_moderna.md`), a divisão detalhada (`docs/TAREFAS.md`), as notas do dataset e os esqueletos de README e arquitetura.
- `src/control.py` e `src/reconciliation.py` existem; além disso, o notebook do Genie Code confirma que há uma Bronze `t4_ingestao_moderna.bronze.movies` acessível no workspace Databricks.
- As pastas `tests/`, `jobs/` e `docs/evidencias/` existem apenas como diretórios-placeholder (`.gitkeep`). Não há ainda testes, `jobs/silver_job.py`, extractor, loader, schemas/configuração, tabelas Bronze, nem evidências de execução no checkout observado.
- O README marca itens técnicos como TODO. Porém, `docs/TAREFAS.md` diz que `README.md` e `config/` são compartilhados e pertencem à P3: a P4 deve preparar conteúdo e solicitar que P3 incorpore as alterações, ou obter um acordo explícito do grupo antes de editar diretamente o README.

Com os resultados do Genie Code, já foi possível executar no Databricks testes de unidade e validação somente leitura da Bronze. No repositório Git ainda é possível avançar em:

1. Ler `src/control.py` e `src/reconciliation.py`, documentar contratos observáveis e preparar testes unitários desses módulos/funções puros; executar os testes só quando as dependências disponíveis permitirem.
2. Definir a especificação da Silver (colunas de saída, regras de flatten/explode, deduplicação, política de nulos e preservação da linhagem) como proposta, sem assumir nomes de colunas diferentes dos contratos publicados por P3.
3. Escrever/atualizar `docs/ARQUITETURA.md` como diagrama proposto e descrição claramente identificada como pendente de confirmação; substituir pela arquitetura real quando P1/P2/P3 entregarem o fluxo implementado.
4. Preparar para P3 os textos de justificativa e instruções do README. A tabela de decisões precisa explicar o porquê das escolhas — não apenas listar decisões — e refletir a implementação efetiva.
5. Preparar a estrutura para evidências, mas sem fabricar capturas ou resultados.

## O que ainda não pode ser concluído (dependências)

| Atividade | Bloqueio atual | Condição para concluir |
|---|---|---|
| Testes de ponta a ponta da ingestão | Notebook P4 validou a Bronze `movies` e transformações in-memory, mas não executou o fluxo Mongo → Landing → Bronze | P1/P2/P3 disponibilizarem jobs/interfaces e executar cenários coordenados |
| Testes de contrato com nomes oficiais | `src/schemas.py`/contrato P3 não está publicado no Git; o próprio notebook marca suas funções como provisórias | P3 publicar schema/contrato e alinhar discrepância do schema Bronze com P2 |
| Job Silver e materialização | Notebook não escreveu tabelas; `_record_hash`, JSON/VARIANT bruto e contrato formal estão ausentes da Bronze observada | Acordo P2/P3 sobre contrato e destino; aprovação de escrita em tabela de desenvolvimento; então implementar e executar job idempotente |
| Validar regras Silver sobre dados reais | Foram medidos dedup/flatten e expansão dos arrays por processamento in-memory, não materialização ou validação pós-escrita | Materializar após alinhamento; validar contagens/chaves/linhagem da Silver gravada |
| As três evidências obrigatórias | Dependem de execução real: full inicial; incremental sem novidades (`qtd_lida_origem = 0`, `SUCCESS`); incremental com novos dados sem duplicar antigos | Pipeline operacional no Databricks e autorização/acesso à fonte e workspace; salvar saída/capturas reais em `docs/evidencias/` |
| Diagrama final e instruções definitivas | Há evidência de uma Bronze real, mas divergente da arquitetura/schema acordados; documentação Git ainda é template | Resolver discrepância e conferir implementação, destinos, gatilhos, formatos, tabelas e parâmetros com as demais frentes |
| Edição direta do README compartilhado | Regras de `docs/TAREFAS.md`: arquivos compartilhados, inclusive `README.md`, pertencem à P3 | P3 incorporar o texto da P4 ou o grupo acordar outra titularidade |
| Fechar `CONTRIBUICOES.md` | Nomes, matrículas e commits dos membros ainda estão em branco | Cada membro informar seus dados e contribuições; completar com `git log` ao final |

## Sequência recomendada

1. **Agora:** preparar testes unitários de funções independentes em `src/control.py` e `src/reconciliation.py`; confirmar dependências e contratos sem acessar credenciais.
2. **Em paralelo:** especificar as transformações Silver e preparar o texto de documentação/diagrama provisório; enviar o conteúdo de README para P3 integrar.
3. **Após P3 publicar schemas:** ajustar testes de contrato e alinhar metadados/linhagem.
4. **Após P1/P2 fornecerem Bronze:** implementar e executar `jobs/silver_job.py`, validar deduplicação, achatamento e explosão de arrays.
5. **Após execução coordenada do pipeline:** capturar as três evidências reais; atualizar documentação para descrever o que foi efetivamente executado e registrar contribuições.

## Referências do repositório

- `docs/TAREFAS.md`: escopo P1–P4, ordem sugerida, decisões fechadas e regras de colaboração/Git.
- `trabalho_final_ingestao_moderna.md`: requisitos R1–R8, entregáveis, rubrica e bônus.
- `docs/SAMPLE_MFLIX.md`: coleções, campos, riscos e observações de watermark.
- `docs/ARQUITETURA.md` e `README.md`: esqueletos atuais; não tratar os exemplos/valores placeholder como arquitetura comprovada.
- `CONTRIBUICOES.md`: registro individual ainda não preenchido.

# Missão final para Databricks Genie Code — concluir P4

Este briefing substitui os briefings P4 anteriores. Anexe também `GENIE_CODE_P4_EXECUCAO.ipynb` e peça ao Genie Code que **continue o notebook, execute o que estiver disponível no workspace e devolva os artefatos/resultados pedidos**.

## Decisão confirmada pelo grupo

P2 e P3 decidiram manter a estrutura atual das tabelas Bronze e a organização existente do projeto Databricks. **Trate essa decisão como aprovada. Não peça que a Bronze seja remodelada para `VARIANT`, não bloqueie Silver pela falta de `_record_hash` e não proponha refazer a ingestão como pré-condição.** Construa a Silver em cima do schema e das tabelas que realmente encontrar.

O notebook de desenvolvimento anterior já observou `t4_ingestao_moderna.bronze.movies` com schema inferido/achatado e executou, somente em memória, 11 testes (11 PASS), além de métricas da Bronze. Use esses achados como referência histórica, mas reinspecione os dados e confirme o workspace atual antes de repetir ou ampliar qualquer execução.

## Objetivo

Completar o máximo possível dos entregáveis P4, desde transformação e testes até job Silver, documentação técnica e bônus de testes, observabilidade e orquestração. Trabalhe mesmo quando existirem pendências: faça as partes independentes, use adaptações seguras e deixe os itens bloqueados com explicação, dado faltante, responsável provável e ação necessária. Não declare concluído o que não foi executado.

## Entregáveis que deve preparar

1. **Silver:** implementar camada/job Silver coerente com o schema Bronze efetivo e com os objetos existentes. Aplicar deduplicação por `_source_id` (se disponível), escolher registro mais recente usando metadado temporal realmente presente, achatar campos aninhados (`imdb`, `tomatoes`) quando existirem, e modelar `cast`/`genres` sem multiplicação cartesiana. Preferir tabela principal 1:1 mais tabelas filhas independentes, se compatível com o ambiente. Preservar `_source_id` e metadados de linhagem disponíveis.
2. **Qualidade e casos difíceis:** tratar chave nula/vazia, structs ausentes/nulos, arrays nulos/vazios/elementos nulos, entrada vazia, schema incompleto e timestamps nulos. Encaminhar ou contabilizar registros inválidos; não descartá-los silenciosamente.
3. **Idempotência e segurança:** escolher estratégia de escrita compatível com os objetos e privilégios existentes; preferir schema/tabelas de desenvolvimento aprovados, operação rerun-safe e sem sobrescrita destrutiva. Primeiro descreva alvo e modo de escrita. Se não houver local de desenvolvimento seguro, entregue código/proposta sem executar escrita e reporte o bloqueio.
4. **Testes:** transformar os testes do notebook anterior em testes reproduzíveis no projeto Databricks. Cobrir flatten, dedup, arrays, nulos, chaves inválidas/quarentena, linhagem, entrada vazia e fluxo integrado. Reportar comando/runtime, contagem PASS/FAIL e falhas reais. Se o projeto Databricks não permitir gravar arquivos no repo, entregar arquivos completos em células/artefatos exportáveis.
5. **README e arquitetura:** entregar texto pronto para integrar ao README e atualizar/copiar `docs/ARQUITETURA.md` com diagrama da arquitetura real, distinguindo elementos confirmados de placeholders. A propriedade de arquivos compartilhados pode ser coordenada pelo grupo; não deixe a ausência de permissão impedir a criação de um draft para P3.
6. **Execução/documentação:** fornecer instruções reproduzíveis, limitações conhecidas, decisões técnicas e resultados. Atualizar `docs/PLANO_P4.md` com o status final observado, resultados, artefatos e bloqueios.
7. **Evidências obrigatórias do enunciado:** procurar e, se o pipeline permitir, coletar evidências reais de (a) full inicial das seis coleções; (b) incremental sem novidades, zero lido e `SUCCESS`; (c) incremental com novidades sem duplicatas antigas. Evidência pode ser saída sanitizada do control log/queries. Não criar dados no Mongo nem disparar cargas que afetem o ambiente compartilhado sem autorização. Se não executável, registrar exatamente por quê e entregar consultas/capturas necessárias para outro membro.
8. **Bônus:** preparar/executar os bônus escolhidos (Silver +4, testes +3, observabilidade/dashboard +3, orquestração +4) tanto quanto permitido pelo ambiente. Observabilidade e orquestração podem depender de P3/grupo: fornecer implementação ou proposta técnica integrável e explicitar a titularidade/pendência, sem duplicar jobs ou recursos existentes.
9. **Contribuições:** produzir um bloco de contribuição P4 e commits/artefatos realizados para integrar em `CONTRIBUICOES.md`; não inventar nome, matrícula, commit Git ou autoria.

## Procedimento obrigatório

1. Inventarie workspace/catálogo/schema/tabelas/volumes/jobs/notebooks e leia o schema efetivo de Bronze. Liste os nomes e tipos sem mostrar linhas com dados pessoais/sensíveis.
2. Confira os metadados temporais e de linhagem realmente disponíveis. Ajuste implementação ao schema existente; mantenha decisões P2/P3 confirmadas.
3. Faça primeiro testes e transformações puros; depois Silver em ambiente de desenvolvimento aprovado; por fim validações e documentação.
4. Antes de qualquer escrita em dados compartilhados, informe objeto, modo e impacto. Não apague, sobrescreva ou altere jobs/tabelas existentes. Se exigir confirmação, pare essa escrita, mas continue tarefas sem dependência.
5. Não exiba nem registre secrets, connection strings, tokens, PII ou dados de usuários/comentários. Não faça commit, push, merge, PR nem alterações no Git remoto.
6. Separe claramente fatos **observados**, ações **executadas**, propostas **não executadas** e itens **bloqueados**.

## Formato da resposta final do Genie Code

Entregue tudo nestas seções:

1. **Inventário confirmado** — tabela completa das tabelas e schemas encontrados, objetos Databricks relevantes e acessibilidade.
2. **Artefatos P4 prontos** — conteúdo/caminho de job Silver, módulos/testes, documentação, dashboard/job quando criados; informe como exportar/baixar/copiar para o repo Git.
3. **Execuções e testes** — runtime, método de execução, resultados por cenário e contagens, erros completos sem conteúdo sensível.
4. **Métricas Bronze/Silver** — linhas de entrada/saída, inválidos, chaves únicas/nulas/duplicadas, cardinalidade das tabelas filhas e verificação de rerun/idempotência quando executada.
5. **Evidências das três cargas** — IDs e saídas sanitizadas, ou `não obtidas` com bloqueio e roteiro exato para obtê-las.
6. **Bônus** — status separado para Silver, testes, observabilidade e orquestração; não marque como concluído sem execução/artefato verificável.
7. **Pendências** — cada item, dependência/fato faltante, responsável provável P1/P2/P3/P4, impacto na nota e próxima ação recomendada.
8. **Resumo para integração Git** — lista de arquivos/trechos a criar ou substituir no branch P4; não declarar que arquivos foram commitados ou atualizados localmente.

O notebook anexo contém contexto histórico, números anteriores e uma sequência de trabalho editável. Confirme esses números com o workspace antes de citá-los como atuais.

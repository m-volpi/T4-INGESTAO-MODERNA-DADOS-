# Tarefas do grupo

## Decisões já fechadas

Ninguém precisa re-decidir isso. Se discordar, leve ao grupo antes de mudar.

| Tema | Decisão |
|---|---|
| Ambiente | Databricks Free Edition |
| Arquitetura | Mongo → landing (JSONL no Volume) → Autoloader → Bronze (Delta) |
| Schema drift | Documento como `VARIANT` + JSON bruto; achatamento só na Silver |
| Idempotência | `MERGE` insert-only por `(_source_id, _record_hash)` |
| Watermark | Guardada no próprio `control_ingestion_log`, sem tabela separada |
| Limiar de qualidade | 0% = SUCCESS · até 1% = PARTIAL · acima = FAILED |
| Bônus escolhidos | Silver (+4), Testes (+3), Observabilidade (+3), Orquestração (+4) |

---

## P1 — Trazer os dados do Mongo

> **Missão:** tirar as 6 coleções do MongoDB e deixar os arquivos na landing, gastando o mínimo de recurso possível.

**Entrega:** `src/extractor.py` · `jobs/ingestion_job.py` · `notebooks/00_setup_secrets.py`
**Vale:** 30 pts (R1 extração + R2 recursos)

**Cuidados:**
- Um único loop para as 6 coleções. Bloco copiado por coleção perde ponto.
- Nada de `list(cursor)`, `collect()` ou `toPandas()`. O sample do professor faz isso — não copie.
- Excluir `password`, `jwt` e `plot_embedding` da projeção.
- `sessions` pode estar vazia: `count = 0` não pode quebrar o pipeline.

**Pronto quando:** as 6 coleções geram arquivos na landing, a URI vem só de `dbutils.secrets`, e você tem 4 técnicas de economia de recurso para justificar no README.

---

## P2 — Montar a camada Bronze

> **Missão:** ler os arquivos da landing e gravar a Bronze em Delta, sem perder nada e sem duplicar nada.

**Entrega:** `src/loader.py` · `jobs/bronze_job.py`
**Vale:** ~32 pts (R6 Bronze + R7 schema + R3 idempotência)

**Cuidados:**
- Bronze é fiel à origem: sem regra de negócio, sem renomear campo, sem descartar coluna.
- Campo novo no Mongo não pode quebrar a carga — é para isso que o `VARIANT` existe.
- Particionar por `_ingestion_date`.
- Checkpoint do Autoloader separado por coleção.

**Pronto quando:** rodar o job duas vezes seguidas não aumenta a contagem da Bronze.

---

## P3 — Controle, rastreabilidade e qualidade

> **Missão:** garantir que dá para responder "o que foi carregado, quando, por qual execução e com qual resultado".

**Entrega:** `src/schemas.py` · `src/config_loader.py` · `src/control.py` · `src/reconciliation.py` · dashboard
**Vale:** ~30 pts (R4 + R5 + R8 + watermark)

**Comece primeiro:** o `src/schemas.py` define os nomes de coluna que P1, P2 e P4 vão usar. Publique no dia 1 e avise o grupo, senão os outros ficam parados.

**Cuidados:**
- O control log precisa gravar **também quando a execução falha** (use `finally`).
- Cuidado com divisão por zero quando a coleção vem vazia ou o incremental não traz novidade.
- Contagem de nulos e duplicados sem `collect()` no DataFrame inteiro.

**Pronto quando:** a watermark sobrevive entre execuções e a 2ª rodada incremental registra `qtd_lida_origem = 0` com `SUCCESS`.

---

## P4 — Silver, testes e documentação

> **Missão:** provar que a pipeline funciona e explicar por que ela foi feita assim.

**Entrega:** `tests/` · `README.md` · `docs/ARQUITETURA.md` · `docs/evidencias/` · `jobs/silver_job.py`
**Vale:** 5 pts de documentação + 7 de bônus

**Ordem sugerida:** testes (não dependem de ninguém) → documentação → evidências → Silver.

**As 3 evidências obrigatórias:**

| # | Execução | O print precisa mostrar |
|---|---|---|
| 1 | Full inicial | 6 coleções processadas, contagens batendo |
| 2 | Incremental sem novidades | `qtd_lida_origem = 0`, `status = SUCCESS` |
| 3 | Incremental com dados novos | Só os novos registros; os antigos não duplicaram |

**Cuidados:**
- O diagrama tem que ser o da solução real, não o template do professor.
- A seção de decisões do README precisa de **justificativa**, não só da decisão.

**Pronto quando:** as 3 evidências estão em `docs/evidencias/` e o `CONTRIBUICOES.md` tem o `git log` de cada membro.

---

## Como trabalhar no git (pelo Databricks)

Ninguém precisa de terminal. Tudo é feito pelo **painel de Git** da Git folder —
o botão com o nome da branch, no topo do notebook.

### Toda vez que você for começar a trabalhar

**1. Confira em qual branch você está.** O nome aparece no topo. Já aconteceu de
alguém abrir o Databricks e estar na branch de outra pessoa sem perceber.

**2. Se estiver na `main`, troque para a sua branch.** Nunca trabalhe direto na
`main` — ela é o que será entregue ao professor.

**3. Clique em `Pull`.** Isso traz o que os outros já enviaram. Pular esse passo
é a causa número um de conflito.

### Enquanto trabalha

Edite normalmente. O Databricks salva sozinho, mas **salvar não é commitar** —
enquanto você não fizer Commit & Push, ninguém mais enxerga seu trabalho.

### Quando terminar um pedaço

**1. Abra o painel de Git.** Ele lista os arquivos que você alterou.

**2. Olhe a lista antes de confirmar.** Se aparecer arquivo que você não mexeu,
desmarque. É comum o `%pip` sujar o cabeçalho de um notebook sem você querer.

**3. Escreva a mensagem** dizendo o que mudou, não o que você fez.
Bom: `Corrige leitura da watermark na carga incremental`.
Ruim: `ajustes`, `teste`, `update`.

**4. Commit & Push.** O código vai para a **sua** branch no GitHub, não para a
`main`.

### Para integrar na `main`

No GitHub: **Pull requests → New pull request**, base `main`, compare a sua branch.

> ⚠️ **A armadilha mais perigosa do projeto.** Nosso repositório é um *fork* do
> repositório do professor. Quando você abre um PR, o GitHub preenche o destino
> com o repositório **dele** por padrão. Confira sempre os dois campos do topo:
>
> ```
> base repository: m-volpi/T4-INGESTAO-MODERNA-DADOS-   <- tem que ser este
> head repository: m-volpi/T4-INGESTAO-MODERNA-DADOS-
> ```
>
> Se aparecer `leivio` no primeiro campo, troque antes de criar. Senão você
> manda uma entrega parcial para o professor sem querer.

### Na hora de mergear

Use **"Create a merge commit"**. Nunca **"Squash and merge"**.

O squash junta todos os commits em um só, assinado por quem clicou no botão. A
nota do trabalho é auditada por `git log --author` de cada integrante — o squash
apagaria a contribuição de quem escreveu o código.

### Se aparecer conflito

**Pare e avise no grupo.** Conflito acontece quando duas pessoas mexem na mesma
parte do mesmo arquivo. Resolver errado apaga o trabalho de alguém. É sempre mais
rápido combinar com a outra pessoa do que tentar adivinhar qual versão fica.

### Nunca commite credencial

Senha, URI de conexão ou token no código custa ponto automaticamente, e apagar
depois não resolve — fica no histórico. Credencial vai no secret scope, e no
código só entra `dbutils.secrets.get(...)`.

### Regras do grupo

- Uma branch por frente: `p1_extracao`, `p2_bronze`, `p3_control_reconciliation`, `p4_tests_silver`
- Nada direto na `main`: sempre branch + PR
- Arquivos compartilhados (`config/`, `README.md`): avise no grupo antes de mexer

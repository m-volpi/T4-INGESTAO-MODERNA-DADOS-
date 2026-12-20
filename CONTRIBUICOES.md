# Registro de Contribuições

## Turma T4

| Membro | Matrícula | Frente | Contribuições principais |
|--------|-----------|--------|--------------------------|
| Luis Marcelo de Araujo Volpi | 2652601/9 | **P1 — Extração** | `src/extractor.py`, `src/config_loader.py`, `jobs/ingestion_job.py`, `config/collections.json`, `config/pipeline_config.yaml`, `notebooks/00_setup_secrets.py`; técnicas de uso de recursos (R2) e justificativas no README; estrutura inicial do repositório; consolidação das branches na `main` |
| Sabrina dos Santos Alves | 2652832/1 | **P2 — Bronze** | `src/loader.py`, `jobs/bronze_job.py`; leitura da landing, colunas de rastreabilidade, particionamento por `_ingestion_date` e quarentena de registros inválidos |
| Maria Gleiciane Araújo Lima dos Santos | 2653001/6 | **P3 — Controle** | `src/control.py`, `src/reconciliation.py`; `control_ingestion_log`, watermark incremental, reconciliação origem × destino e limiares de qualidade; dashboard de observabilidade |
| Francisco Alessandro Carvalho Evaristo | 2652573/0 | **P4 — Silver e documentação** | `src/silver.py`, `jobs/silver_job.py`, `tests/test_silver.py`; normalização da camada Silver, documentação de arquitetura e evidências |

> Escopo detalhado de cada frente em [docs/TAREFAS.md](docs/TAREFAS.md).

---

## Detalhamento por commit

Saída de `git log --oneline --no-merges --author="<nome>"` sobre a `main`.

### Luis Marcelo de Araujo Volpi — P1

```
772b58d docs: explica load_type full na primeira carga de colecao incremental
ae541a1 docs: justificativas das tecnicas de uso de recursos (R2) e excecoes do R6
b6e6315 Conta apenas registros faltantes como divergencia
06c9bb1 Adiciona job de ingestao, configuracao externalizada e loader
d5d9f82 Valida que o campo de watermark nao esteja na projection
5233910 Adiciona MongoExtractor: leitura em lotes, projection pushdown, retry com backoff
40687c2 Adiciona notebook 00_setup_secrets (secret scope conn-db via widget)
a1a0d44 docs: ajusta verificação de credenciais para buscar formato de connection string
bffbef3 docs: estrutura inicial do projeto e divisão de tarefas
```

Mais os commits de merge que consolidaram as quatro frentes na `main`.

### Sabrina dos Santos Alves — P2

```
1bc54de Implementa carga Bronze com loader e bronze_job
```

### Maria Gleiciane Araújo Lima dos Santos — P3

```
ef8d4f3 fix: filtra apenas SUCCESS no watermark e cria schema no log
3a1ea5e feat: implementa controle e reconciliacao do P3
```

### Francisco Alessandro Carvalho Evaristo — P4

```
8675b28 feat: implementa camada silver e entregaveis P4
c7e663d docs: registra plano e briefing das atividades P4
```

---

## Observações sobre o histórico

**Identidades git duplicadas.** Dois integrantes commitaram com mais de um nome,
porque o Databricks e o GitHub usam perfis diferentes:

| Integrante | Identidades no histórico |
|---|---|
| Luis Marcelo de Araujo Volpi | `m-volpi`, `Marcelo Volpi` |
| Sabrina dos Santos Alves | `sabrinassantoss`, `Sabrina Santos` |

Ao auditar por autor, considere as duas formas. Exemplo:

```bash
git log --oneline --perl-regexp --author="m-volpi|Marcelo Volpi"
```

**Fluxo de trabalho.** Cada frente foi desenvolvida em branch própria
(`p1_extracao`, `p2_bronze`, `p3_control_reconciliation`, `p4_tests_silver`) e
integrada à `main` por merge commit. O squash foi evitado deliberadamente, para
preservar a autoria individual de cada commit.

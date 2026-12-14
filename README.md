# Ingestão Moderna de Dados — `sample_mflix` → Bronze

> Trabalho Final · Engenharia de Dados · Unifor
> **Grupo:** `<preencher>` · **Turma:** `<preencher>`

Pipeline de ingestão que extrai as coleções do `sample_mflix` (MongoDB) e as
materializa numa camada Bronze em Delta, com rastreabilidade por registro,
controle de execuções e carga incremental idempotente.

---

## Sumário

- [Arquitetura](#arquitetura)
- [Decisões técnicas](#decisões-técnicas)
- [Como executar](#como-executar)
- [Evidências de execução](#evidências-de-execução)
- [Limitações conhecidas](#limitações-conhecidas)

---

## Arquitetura

> **TODO (P4):** diagrama + descrição. Versão completa em [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

Fluxo em dois estágios:

```
MongoDB sample_mflix  →  Landing (JSONL no Volume)  →  Bronze (Delta)  →  Silver
                                    ↑ Autoloader
                         control_ingestion_log registra cada etapa
```

---

## Decisões técnicas

> Cada linha abaixo precisa virar um parágrafo com a **justificativa** — é isso
> que a rubrica avalia, não a decisão em si.

| Tema | Decisão | Justificativa |
|---|---|---|
| Arquitetura | Dois estágios (landing + Autoloader) | *TODO* |
| Formato da landing | *TODO* | *TODO* |
| Schema drift (R7) | *TODO* | *TODO* |
| Idempotência (R3) | *TODO* | *TODO* |
| Persistência da watermark | *TODO* | *TODO* |
| Particionamento da Bronze | *TODO* | *TODO* |
| Nomenclatura catálogo/schema/tabela | *TODO* | *TODO* |

### Boas práticas de uso de recursos (R2)

Seis técnicas implementadas em `src/extractor.py`. Os números abaixo vêm das
execuções registradas em `bronze.control_ingestion_log` (13/12/2026).

**1. Leitura em fatias, sem materialização**

O cursor do MongoDB é consumido com `itertools.islice` em fatias de
`records_per_file`, e cada fatia é gravada antes de a próxima ser lida. Em
momento algum a coleção inteira existe em memória — o pico do driver é o
tamanho de uma fatia, não o da coleção.

Não há `list(cursor)`, `collect()` nem `toPandas()` no módulo de extração. A
alternativa comum (`docs = [d for d in cursor]`) carregaria os 50.323
documentos de `comments` no driver de uma vez; com a leitura em fatias, o
mesmo volume é processado em 6 arquivos de no máximo 10.000 documentos.

**2. Projection pushdown**

Campos são descartados **na origem**, via projeção por exclusão no `find()`,
não depois de trafegarem. O caso mais significativo é
`embedded_movies.plot_embedding`: 1.500 documentos × ~1.536 floats ≈ 18 MB que
nunca saem do servidor. A coleção inteira foi extraída em 0,784 s.

A projeção é **sempre por exclusão** (`{campo: 0}`), nunca por inclusão. Uma
lista de inclusão descartaria em silêncio qualquer campo novo que aparecesse na
origem — inaceitável numa camada que precisa ser fiel ao que veio (R6). Por
exclusão, só sai o que foi retirado deliberadamente, e cada exclusão está
justificada na seção seguinte.

**3. Filtro de watermark aplicado na origem**

A cláusula `$gt` da carga incremental vai dentro do `find()`, de modo que o
MongoDB resolve o filtro e só os documentos novos trafegam. A segunda execução
de `comments` leu **0 documentos em 0,831 s** — contra 50.323 documentos da
primeira. Filtrar no Spark, depois de transferir, custaria o tráfego completo a
cada execução.

O tipo do campo importa e é parametrizado por coleção
(`config/collections.json`): `comments.date` é ISODate e exige `datetime` no
filtro; `movies.lastupdated` é string e usa comparação lexicográfica. Passar
uma string num campo ISODate **não gera erro** — o MongoDB compara tipos BSON
distintos e devolve zero documentos. Seria uma carga incremental falhando em
silêncio, e por isso o `watermark_type` é explícito na configuração.

**4. Reuso de conexão (pooling)**

Um único `MongoClient` é criado por execução e reaproveitado nas 6 coleções. O
cliente mantém um pool de conexões próprio, então as seis extrações
compartilham o mesmo handshake TCP/TLS e a mesma autenticação. A conexão é
preguiçosa: nada é aberto na construção, só na primeira operação de rede.

**5. Retry com backoff exponencial e jitter**

Chamadas de rede são decoradas com `@with_retry`, que espera
`initial_backoff × multiplier^tentativa`, limitado por `max_backoff`, com *full
jitter* para que execuções concorrentes não voltem todas no mesmo instante.

Apenas três exceções são re-tentadas — `AutoReconnect`, `NetworkTimeout` e
`ServerSelectionTimeoutError` — porque são falhas transitórias. Erro de query,
de permissão ou de lógica propaga de imediato: re-tentar só atrasaria a falha e
esconderia o defeito.

Na leitura, o retry é **retomável**: o cursor é ordenado por `_id` e, numa
queda de rede, reabre a partir do último documento efetivamente gravado em
disco. A fatia interrompida é relida inteira, sem perda e sem duplicação.

**6. Controle do tamanho dos arquivos na landing**

`records_per_file` é definido por coleção, para equilibrar o número de arquivos
contra o tamanho de cada um — o problema de *small files* a jusante é tão caro
quanto arquivos grandes demais. `comments` usa 10.000 registros por arquivo
(6 arquivos), `movies` 5.000 (5 arquivos) e `embedded_movies` 2.000, por serem
documentos largos.

#### Sobre os `collect()` da camada de controle

`src/control.py` usa `.collect()` em dois pontos, ambos sobre resultados de
cardinalidade fixa: a leitura da watermark (`.limit(1)`) e a agregação de
máximo (uma linha). O que o R2 proíbe é materializar coleções inteiras no
driver; trazer uma única linha de volta é o uso correto da API.

#### Primeira carga de uma coleção incremental

No `control_ingestion_log`, `comments` aparece com `load_type = full` na
primeira execução, embora esteja configurada como `incremental` em
`config/collections.json`. Não é inconsistência: sem watermark anterior, o
filtro da origem é vazio e a carga é, de fato, completa. A coluna registra o
que **aconteceu** na execução, não o que está configurado. A partir da segunda
execução a coleção passa a `incremental`, usando a marca gravada pela primeira.

### Exceções à fidelidade da Bronze (R6)

A Bronze preserva o documento como veio. Três campos são a exceção, excluídos
na projeção da origem:

| Campo | Coleção | Motivo |
|---|---|---|
| `password` | `users` | Hash bcrypt. Sem valor analítico, e replicar hash de senha para o data lake amplia a superfície de exposição sem contrapartida |
| `jwt` | `sessions` | Token de sessão é credencial ativa, não dado analítico |
| `plot_embedding` | `embedded_movies` | ~18 MB de vetores (1.500 × ~1.536 floats) sem uso no escopo do trabalho. Custo de memória e tráfego desproporcional |

As duas primeiras são decisões de **segurança**; a terceira, de **custo**. Em
um cenário real em que os embeddings fossem necessários, a exclusão seria
revista — ela é consequência do escopo, não uma regra permanente.

Nenhum outro campo é descartado. `fullplot` e `poster`, por exemplo, são
grandes e pouco usados, mas descartá-los seria conveniência, não necessidade —
e é exatamente o que o R6 proíbe.

### Limiares de reconciliação (R8)

> Qual divergência dispara `PARTIAL` e qual dispara `FAILED`. *TODO (P3)*

---

## Como executar

> *TODO:* pré-requisitos, criação do secret scope, ordem dos jobs, parâmetros.

**Credenciais:** a URI do MongoDB vive em um Databricks Secret Scope, criado por
um notebook separado do projeto. Nenhuma credencial é versionada.

Verificação antes de cada push. O comando procura o *formato* de uma connection
string com senha embutida (`usuario:senha@host`), olhando só as linhas que o
grupo adicionou — buscar pela palavra "password" devolve dezenas de falsos
positivos vindos da própria documentação e do histórico herdado do professor:

```bash
git log -p upstream/main..HEAD | grep "^+" | grep -nE "://[^/ ]*:[^@ ]*@"
```

---

## Evidências de execução

| # | Execução | Evidência |
|---|---|---|
| 1 | Carga full inicial | *TODO* |
| 2 | Incremental sem novidades | *TODO* |
| 3 | Incremental com dados novos | *TODO* |

Arquivos em [docs/evidencias/](docs/evidencias/).

---

## Limitações conhecidas

> *TODO.* Seção valorizada: reconhecer limite é maturidade de engenharia.
> Candidatos: watermark lexicográfica de `movies.lastupdated`, documentos sem o
> campo de watermark, `plot_embedding` descartado, restrições do Free Edition.

---

## Organização do trabalho

Divisão de tarefas, decisões fechadas e regras de git em
[docs/TAREFAS.md](docs/TAREFAS.md). Contribuições individuais em
[CONTRIBUICOES.md](CONTRIBUICOES.md).

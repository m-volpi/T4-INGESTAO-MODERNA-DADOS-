# Ingestão Moderna de Dados — `sample_mflix` → Bronze

> Trabalho Final · Engenharia de Dados · Unifor
> **Turma:** T4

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

Diagrama completo e descrição das camadas em [docs/ARQUITETURA.md](docs/ARQUITETURA.md).

Fluxo em dois estágios:

```
MongoDB sample_mflix  →  Landing (JSONL no Volume)  →  Bronze (Delta)  →  Silver
                                    ↑ Autoloader
                         control_ingestion_log registra cada etapa
```

---

## Decisões técnicas

| Tema | Decisão | Justificativa |
|---|---|---|
| Arquitetura | Dois estágios: extração para uma landing, carga da landing para a Bronze | Separa *extract* de *load*. Uma falha na Bronze não exige reler o MongoDB, e a landing vira o registro imutável do que a origem devolveu naquele instante |
| Formato da landing | JSON Lines com gzip, um documento por linha | O MongoDB é schemaless; JSON preserva a estrutura heterogênea sem impor esquema na extração. Uma linha por documento permite escrever em fatias e ler em paralelo |
| Schema drift (R7) | Documento preservado íntegro, com coluna de *rescue* para o que não converter | Campo novo não quebra a carga, campo ausente não gera erro e tipo divergente não é forçado. O custo é empurrar tipagem e achatamento para a Silver |
| Idempotência (R3) | Watermark persistida no log de controle; cada execução grava em diretório próprio na landing | Reexecutar não reprocessa o que já entrou, porque o filtro da origem parte da última marca bem-sucedida. Limitação conhecida descrita ao final |
| Persistência da watermark | Derivada do próprio `control_ingestion_log`, sem tabela separada | Fonte única de verdade. Uma tabela paralela pode dessincronizar — avançar a marca numa execução que depois falhou causaria perda silenciosa |
| Status que avança a watermark | Apenas `SUCCESS` | Em execução `PARTIAL` faltam registros no destino. Avançar a marca faria com que nunca mais fossem lidos |
| Particionamento da Bronze | Por `_ingestion_date` | Alinha a partição à granularidade de carga: uma execução escreve em uma partição, e consultas por janela de ingestão podem podar arquivos |
| Nomenclatura | `t4_ingestao_moderna.<camada>.<coleção>` | Catálogo nomeado pelo trabalho; um schema por camada (`landing`, `bronze`, `silver`); tabela com o nome da coleção de origem, sem renomear |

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

Ao final de cada coleção o pipeline compara a contagem na origem com a
quantidade efetivamente gravada e classifica a execução:

| Divergência | Status | Efeito |
|---|---|---|
| 0% | `SUCCESS` | Watermark avança |
| acima de 0% e até 1% | `PARTIAL` | Watermark **não** avança; a coleção é relida na execução seguinte |
| acima de 1% | `FAILED` | Watermark não avança e a execução termina com erro |

A divergência conta apenas registros **faltantes**:

```
faltando = max(0, qtd_lida_origem - qtd_gravada_destino)
divergencia_pct = faltando / qtd_lida_origem * 100
```

O `max(0, ...)` é deliberado. Documentos inseridos na origem entre a contagem e
a leitura fazem a quantidade gravada superar a contagem — isso não é perda de
dado, é corrida benigna, e não pode virar `PARTIAL`.

Coleção vazia ou carga incremental sem novidades resulta em `SUCCESS` com
quantidade zero, sem divisão por zero.

---

## Como executar

### Pré-requisitos

- Workspace Databricks com Unity Catalog e compute serverless
- Acesso de leitura ao MongoDB com o banco `sample_mflix`

### 1. Infraestrutura (uma vez)

```sql
CREATE CATALOG IF NOT EXISTS t4_ingestao_moderna;
CREATE SCHEMA  IF NOT EXISTS t4_ingestao_moderna.landing;
CREATE SCHEMA  IF NOT EXISTS t4_ingestao_moderna.bronze;
CREATE SCHEMA  IF NOT EXISTS t4_ingestao_moderna.silver;
CREATE VOLUME  IF NOT EXISTS t4_ingestao_moderna.landing.mflix;

GRANT ALL PRIVILEGES ON CATALOG t4_ingestao_moderna TO `<cada integrante>`;
```

Ser dono do catálogo não concede acesso às tabelas criadas por outra pessoa —
o `GRANT` acima é necessário para todos, inclusive para quem criou o catálogo.

### 2. Secret scope (uma vez)

Execute [`notebooks/00_setup_secrets.py`](notebooks/00_setup_secrets.py). Ele
cria o scope `conn-db` e grava a URI na chave `cnn-mongodb-sampleflix`.

A URI é informada **no widget**, em tempo de execução. Ela nunca aparece no
código nem no arquivo versionado.

### 3. Extração: origem → landing

Execute [`jobs/ingestion_job.py`](jobs/ingestion_job.py).

| Widget | Valores |
|---|---|
| `collections` | vazio para todas as 6, ou lista separada por vírgula |
| `modo_carga` | `auto` (respeita `collections.json`), `full` ou `incremental` |

### 4. Carga: landing → Bronze

Execute [`jobs/bronze_job.py`](jobs/bronze_job.py).

| Widget | Valores |
|---|---|
| `collections` | vazio para todas |
| `source_run_id` | vazio usa a execução mais recente da landing |

> Limpe o `source_run_id` entre execuções. Preenchido, ele reprocessa sempre a
> mesma pasta.

### 5. Silver (opcional)

Execute [`jobs/silver_job.py`](jobs/silver_job.py).

### Acompanhamento

```sql
SELECT collection, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, duracao_seg, status
FROM t4_ingestao_moderna.bronze.control_ingestion_log
ORDER BY start_time DESC;
```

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

| # | Execução | Resultado | Arquivo |
|---|---|---|---|
| 1 | Carga full inicial | 6 coleções, 77.119 documentos lidos e gravados, todas `SUCCESS` | [execucao_01_full_load.md](docs/evidencias/execucao_01_full_load.md) |
| 2 | Incremental sem novidades | `comments` incremental, `qtd_lida_origem = 0`, `SUCCESS` | [execucao_02_incremental_sem_novidades.md](docs/evidencias/execucao_02_incremental_sem_novidades.md) |
| 3 | Incremental com dados novos | 3 documentos inseridos na origem, 3 lidos; Bronze de 50.330 para 50.333 sem duplicação | [execucao_03_incremental_com_dados.md](docs/evidencias/execucao_03_incremental_com_dados.md) |

Arquivos em [docs/evidencias/](docs/evidencias/).

---

## Limitações conhecidas

**Reexecução da Bronze sobre a mesma landing duplica registros.** A gravação em
`src/loader.py` é `append`, protegida apenas por verificação do `_ingestion_id`
do lote. Como cada execução gera um identificador novo, reprocessar a mesma
pasta da landing insere os documentos outra vez. A proteção efetiva seria um
`MERGE` por `(_source_id, _record_hash)`, que não chegou a ser implementado. As
execuções de evidência foram conduzidas sem reprocessar pasta alguma, por isso
nenhuma duplicação ocorreu — `COUNT(*)` e `COUNT(DISTINCT _source_id)` coincidem
na Bronze.

**A watermark de `movies` depende de comparação lexicográfica.** O campo
`lastupdated` é string no formato `YYYY-MM-DD HH:MM:SS.nnnnnnnnn`, não ISODate.
A comparação funciona porque o formato é de largura fixa, mas qualquer documento
gravado em formato diferente ficaria fora da janela incremental sem gerar erro.

**Documentos sem o campo de watermark entram só na carga inicial.** Em `movies`,
documentos sem `lastupdated` são capturados pela primeira carga completa. Caso
um documento assim seja inserido depois, ele não será visto pelas cargas
incrementais, porque não há valor a comparar.

**`plot_embedding` não é ingerido.** São cerca de 18 MB de vetores sem uso no
escopo do trabalho. É a única exclusão motivada por custo, e não por segurança.

**A origem é compartilhada.** O MongoDB utilizado é o fornecido pela disciplina
e recebe inserções de outras turmas. As contagens variam entre execuções, e
`movies` e `embedded_movies` divergem dos volumes de referência do enunciado —
ver a seção seguinte.

**Restrições do Databricks Free Edition.** Apenas compute serverless, um SQL
warehouse 2X-Small e no máximo 5 tarefas de job concorrentes por conta. O
controle de paralelismo é feito por configuração da pipeline, não por
dimensionamento de cluster.

**Interrupção acidental registrada no log.** A primeira tentativa de carga
Bronze da evidência 1 foi interrompida manualmente e aparece como
`bronze_movies` com status `FAILED` e zero registros. A linha foi mantida de
propósito: demonstra que o `control_ingestion_log` registra falhas, não apenas
sucessos.

### Divergência entre a origem e os volumes do enunciado

| Coleção | Enunciado | Medido | Situação |
|---|---|---|---|
| movies | ~21.000 | 23.539 | acima da referência |
| comments | ~50.000 | 50.330 | dentro |
| users | ~185 | 185 | exato |
| theaters | ~1.500 | 1.564 | dentro |
| sessions | ~1–10 | 1 | dentro |
| embedded_movies | ~3.500 | **1.500** | menos da metade |

Apenas `embedded_movies` está fora de qualquer margem razoável. A pipeline
ingere o que a origem apresenta — a divergência é da fonte fornecida, não do
processamento.

---

## Organização do trabalho

Divisão de tarefas, decisões fechadas e regras de git em
[docs/TAREFAS.md](docs/TAREFAS.md). Contribuições individuais em
[CONTRIBUICOES.md](CONTRIBUICOES.md).

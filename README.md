# pipeline-ans-saude

**Custo e receita das Unimeds, trimestre a trimestre, com dados abertos da
ANS.** O pipeline junta três fontes públicas que não foram feitas para trabalhar
juntas e entrega, para cada Unimed e trimestre, a receita, o custo assistencial,
a sinistralidade e o custo por beneficiário, com histórico e conferência de
qualidade.

Trabalho final da disciplina Orquestração de Workflows (PUC Minas), com Apache
Airflow, dbt e Postgres, tudo em Docker. Para rodar, vá direto a
[Como subir do zero](#como-subir-do-zero).

<!-- VIDEO: ao publicar, trocar LINK e tirar esta marcação de comentário.
**Vídeo de apresentação (9 min):** [assistir](LINK). Não precisa de login.
-->

## O problema e o contexto

As operadoras de plano de saúde enviam cadastro, contabilidade e número de
beneficiários à ANS (Agência Nacional de Saúde Suplementar), que publica tudo em
[dados abertos](https://dadosabertos.ans.gov.br/FTP/PDA/). É o material
necessário para acompanhar custo e receita do setor, mas ele não vem pronto para
análise. Uma pergunta simples, como "quanto esta Unimed gastou por beneficiário
em cada trimestre?", esbarra em uma dificuldade diferente em cada fonte:

| Fonte | Dificuldade | O que o pipeline faz |
|---|---|---|
| **Cadastro**, todo dia | Traz só a situação de hoje: quando uma operadora muda de nome ou de cidade, a versão anterior some | Guarda uma foto por dia e monta o histórico (CDC) |
| **Contabilidade**, por trimestre | Os valores vêm acumulados no ano, o formato mudou desde 2017 e trimestres antigos são republicados com o mesmo nome | Unifica os formatos, separa o valor de cada trimestre e recarrega o que foi republicado |
| **Beneficiários**, por mês | O ritmo é outro: para dividir o custo por pessoa, é preciso alinhar mês e trimestre | Usa o último mês do trimestre e calcula receita e custo por beneficiário |

Feito à mão, esse trabalho se repetiria a cada publicação. Aqui ele roda sozinho
e é conferido por testes antes de chegar à tabela final.

Escolhi as Unimeds porque são centenas de cooperativas independentes, cada uma
com registro próprio na ANS, o que torna natural comparar uma com a outra.

## Resultado

A tabela final tem 10.440 linhas: 290 Unimeds, ativas e canceladas, em 39
trimestres (1T2017 a 3T2026). As cinco maiores por receita no 3T2026:

| Operadora | Receita (R$ mi) | Custo assistencial (R$ mi) | Sinistralidade em 12 meses | Custo por beneficiário/mês (R$) |
|---|--:|--:|--:|--:|
| Unimed Belo Horizonte | 2.205 | 1.698 | 76,8% | 349 |
| Unimed CNU (Central Nacional) | 2.032 | 1.336 | 70,3% | 260 |
| Unimed Porto Alegre | 1.260 | 1.127 | 86,4% | 572 |
| Unimed Curitiba | 1.135 | 994 | 84,8% | 485 |
| Unimed Fortaleza | 867 | 762 | 86,7% | 695 |

Sinistralidade é a parte da receita gasta com atendimento. A mediana das
Unimeds no 3T2026, em 12 meses, é de 79,3%.

**Qualidade dos dados:** 9.825 das 10.440 linhas (94,1%) passaram em todas as
conferências. As outras 615 são publicadas com sinalização, e cada ocorrência
vira uma linha em `gold.inconsistencias`, com o motivo:

| Ponto a conferir | Ocorrências | Operadoras |
|---|--:|--:|
| Receita por beneficiário variou mais de 50% de um trimestre para o outro | 374 | 161 |
| Sinistralidade fora da faixa de 20% a 150% | 190 | 65 |
| Receita ou custo zerado ou negativo | 187 | 63 |
| Contabilidade sem beneficiários no trimestre | 65 | 27 |
| Operadora com contabilidade e sem cadastro | 9 | 9 |
| Conta que não fecha com a soma das filhas | 1 | 1 |

Uma linha pode ter mais de um ponto. A sinalização pede contexto, não aponta erro
da operadora: 25 das 27 sem beneficiários, por exemplo, são operadoras já
canceladas que seguiram entregando a contabilidade. O item "sem cadastro" olha
todas as operadoras da ANS, não só as Unimeds.

Números da carga de 19/12/2026. Eles mudam quando a ANS publica ou corrige
dados.

## Arquitetura

O projeto junta dois temas do enunciado: **arquitetura medalhão** (bronze,
silver e gold) e **CDC**, a captura de mudanças, no cadastro.

```mermaid
flowchart LR
  subgraph ans["Dados abertos da ANS"]
    f1["Cadastro<br/>ativas e canceladas"]
    f2["Contabilidade<br/>trimestral"]
    f3["Beneficiários<br/>mensal"]
  end

  subgraph ing["Airflow: ingestão"]
    d1["ingestao_cadop<br/>todo dia, 08:00"]
    d2["ingestao_contabil<br/>1 execução por trimestre"]
    d4["revisao_contabil<br/>segunda, 09:00"]
    d3["ingestao_beneficiarios<br/>todo dia, 08:30"]
  end

  subgraph dw["Postgres do projeto"]
    b[("bronze<br/>dado como a ANS publica")]
    s[("silver e snapshots<br/>dado limpo e histórico")]
    g[("gold<br/>métricas e inconsistências")]
    m[("meta.execucoes<br/>falhas e novas tentativas")]
  end

  t["transformacao_dbt<br/>dbt + testes, via Cosmos"]

  f1 --> d1
  f2 --> d2
  f2 --> d4
  f3 --> d3
  d1 --> b
  d2 --> b
  d4 --> b
  d3 --> b
  b -- "carga concluída<br/>dispara (asset)" --> t
  t --> s
  s --> g
  ing -. "callbacks" .-> m
  t -. "callbacks" .-> m
```

| Camada | O que guarda |
|---|---|
| `bronze` | O dado como veio, em texto, com a data da carga. O cadastro guarda uma foto por dia |
| `snapshots` | O CDC: cada versão do cadastro de uma operadora, com início e fim de validade |
| `silver` | Dado tipado e limpo, com os formatos antigos e novos da contabilidade unificados e o valor de cada trimestre separado do acumulado |
| `gold` | `fct_operadora_trimestre` (métricas), `dim_operadoras` (cadastro com histórico) e `inconsistencias` |

A transformação não tem horário. Cada carga, ao terminar, avisa o Airflow que a
bronze mudou (um *asset*), e isso dispara o dbt. Cada modelo é uma task, seguida
dos seus testes: se um teste estrutural falha, o que depende daquele modelo não
roda.

### Como cada requisito é atendido

| Requisito | No projeto |
|---|---|
| Agendamento ou trigger | Ingestões por cron; transformação por evento, quando a bronze é atualizada |
| Resiliência | 3 novas tentativas com espera crescente nas ingestões, limite de 30 minutos por execução e callbacks de falha. [Testado tirando a ANS do ar](docs/evidencias/README.md#3-resiliência-a-falhas) |
| Idempotência | Apagar e gravar na mesma transação; testes automáticos carregam cada fonte duas vezes e comparam o resultado |
| Modularidade | Uma DAG por fonte, lógica de carga em módulos próprios e uma task por modelo do dbt |
| Persistência | Postgres próprio, separado do banco interno do Airflow |
| Observabilidade | Interface do Airflow, falhas e novas tentativas em `meta.execucoes`, frescor das fontes e documentação do dbt |

## Ferramentas e por que cada uma

| Ferramenta | Por que escolhi | O que descartei |
|---|---|---|
| **Apache Airflow 3.4.0**, com Celery | O trabalho é em lote, com calendário, histórico a recarregar (backfill) e camadas que dependem umas das outras. O Airflow 2 está em fim de vida desde abril de 2026 | Prefect, que usei em outra atividade da disciplina: aqui, a integração com o dbt pelo Cosmos pesou mais |
| **dbt Core 1.12.8** | Transformação em SQL com testes, histórico (`snapshot`) e documentação no mesmo projeto | |
| **Astronomer Cosmos 1.16.0** | Transforma cada modelo do dbt numa task: vejo e refaço só o que falhou | Um `dbt build` numa task só, mais rápido, mas uma caixa-preta |
| **Postgres 16.15** | Vários contêineres gravam ao mesmo tempo | DuckDB, que é um arquivo e tem problema de concorrência nesse uso |
| **Docker Compose** | Sobe tudo com um comando, com versões fixas | |

O MLflow é opcional no enunciado e ficou de fora: o projeto não treina modelo.

## Decisões técnicas

As que mais pesaram. O relato completo, com o que deu errado no caminho, está em
[`docs/decisoes.md`](docs/decisoes.md).

- **CDC comparando fotos.** O cadastro não tem coluna de última atualização,
  então não há como pedir "só o que mudou". Guardo a foto de cada dia, e o
  `dbt snapshot` compara uma com a anterior (estratégia `check`).
- **Idempotência por substituição.** Cada carga apaga e regrava a sua fatia (o
  dia, o trimestre ou o arquivo inteiro) numa única transação. Se cair no meio,
  vale o que estava antes. A DAG do cadastro recusa refazer um dia passado,
  porque gravaria a foto de hoje com data antiga.
- **Erro de estrutura bloqueia, valor atípico é sinalizado.** Chave duplicada ou
  campo obrigatório vazio impede a publicação. Já uma sinistralidade fora da
  faixa é publicada com sinalização: se todo valor atípico bloqueasse, a gold
  nunca sairia; se eu apagasse a linha, a operadora sumiria da comparação.
- **Só baixa o que mudou.** Beneficiários, canceladas e republicações da
  contabilidade são conferidos pela data de publicação do arquivo. Sem novidade,
  nada é recarregado.
- **Transformação separada da ingestão.** Com o dbt disparado pela carga, ele
  nunca roda sobre dado pela metade nem depende de adivinhar um horário.
- **Teste do zero.** Subi um clone novo seguindo só este README: tudo ficou
  verde e a gold estava vazia. Corrigi a causa e criei um teste que reprova se
  um trimestre carregado não chegar à gold.

### Limitações

- O histórico do cadastro começa na primeira foto guardada, porque a ANS não
  publica as anteriores. Trimestres mais antigos usam a primeira versão
  conhecida.
- As falhas ficam registradas no banco, mas ninguém recebe aviso por e-mail ou
  mensagem.
- As credenciais padrão servem só para uso local.

## Como subir do zero

### Pré-requisitos

- Docker Engine com Docker Compose **2.24 ou mais recente**
  (`docker compose version`).
- Pelo menos 4 GB de memória para o Docker (8 GB recomendado).
- Linux, WSL 2 ou macOS.

### Subir

```bash
git clone https://github.com/crystyanalencar/pipeline-ans-saude.git
cd pipeline-ans-saude
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up -d
```

O `.env` com o seu usuário é para Linux e WSL: sem ele o projeto sobe igual,
mas o `airflow-init` passa as pastas do clone para o usuário 50000, e editar ou
apagar um arquivo passa a exigir `sudo`. No macOS a linha é dispensável.

Na primeira vez o `airflow-init` constrói a imagem própria
(`docker/Dockerfile`), cria o banco de metadados e o usuário da interface, e o
serviço `dw-schema` aplica o DDL do banco do projeto
(`docker/postgres-dw/init/`: tabelas da bronze e o registro de execuções em
`meta`). Os scripts são idempotentes e rodam a cada `docker compose up`, então
tabela nova chega também a um banco que já tem dados; mudança de coluna em
tabela existente exige `ALTER TABLE` à mão. Aguarde os serviços ficarem `healthy` (`docker compose ps`).

- Airflow: <http://localhost:8080>, usuário `airflow`, senha `airflow`.
- Banco de dados do projeto (Postgres): `localhost:5433`, banco `ans`,
  usuário `ans`, senha `ans`.

São credenciais de desenvolvimento local, com valores padrão no próprio
`docker-compose.yaml`.

### Carregar os dados

As DAGs nascem pausadas. Antes de ativar, confira se o Airflow já leu as cinco
(`ingestao_beneficiarios`, `ingestao_cadop`, `ingestao_contabil`,
`revisao_contabil` e `transformacao_dbt`); se faltar alguma, espere um minuto e
repita:

```bash
docker compose exec airflow-scheduler airflow dags list
```

Com as cinco na lista, ative todas:

```bash
docker compose exec airflow-scheduler airflow dags unpause --treat-dag-id-as-regex -y '.*'
```

Ative depois das 08:00 de Brasília. Antes disso, a primeira execução do cadastro
é a do dia anterior e falha, porque a ANS só publica a foto do dia; a execução
das 08:00 faz a carga normalmente.

Ao serem ativadas, as ingestões do cadastro, dos beneficiários e do último
trimestre da contabilidade já rodam uma vez, e cada carga dispara a
`transformacao_dbt`. As primeiras execuções podem trazer a gold ainda sem
linhas, até a contabilidade chegar. Para ter também os 12 meses anteriores
(sinistralidade de 12 meses e variação entre trimestres), carregue os últimos
cinco trimestres, cerca de 2 minutos:

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id ingestao_contabil --from-date 2025-10-01 --to-date $(date +%F) \
  --max-active-runs 2
```

O histórico completo, desde 2017, está em
[Carregar o histórico da contabilidade](#carregar-o-histórico-da-contabilidade).

### Configuração opcional (`.env`)

Sem `.env` o projeto sobe com os padrões. Para personalizar, acrescente ao
`.env` (o `.env.example` traz o modelo):

- `AIRFLOW_UID`: no Linux/WSL, use o seu usuário (`id -u`), para que os
  arquivos criados pelo Airflow (logs) não fiquem com outro dono.
- `FERNET_KEY`: chave que criptografa senhas de conexões no banco do Airflow.
  Para gerar: `openssl rand -base64 32 | tr '+/' '-_'`.
- `DW_USER` / `DW_PASSWORD`: credenciais do banco do projeto.
- `AIRFLOW_PORT`: porta da interface do Airflow no host (padrão `8080`), se
  ela já estiver ocupada.
- `DW_HOST_PORT`: porta do banco do projeto no host (padrão `5433`).

### Depois de mudar o `docker/Dockerfile`

```bash
docker compose up -d --build
```

Só o `airflow-init` constrói a imagem; os demais serviços do Airflow usam a
mesma imagem.

### Carregar o histórico da contabilidade

A `ingestao_contabil` cria uma run por trimestre no 1º dia do trimestre
seguinte. Os trimestres anteriores, desde 2017, entram por backfill (uma run
por trimestre, duas de cada vez; cerca de 40 minutos e 4 GB no banco):

```bash
docker compose exec airflow-scheduler airflow backfill create \
  --dag-id ingestao_contabil --from-date 2017-04-01 --to-date $(date +%F) \
  --max-active-runs 2
```

Toda segunda a `revisao_contabil` recarrega os trimestres que a ANS
republicou.

Sem o backfill, a transformação roda, mas o teste
`cnu_trimestres_de_referencia` avisa que os trimestres usados nas
conferências da Unimed CNU (2019 e 2T2026) ainda não foram carregados.

### Beneficiários

Ao ativar a `ingestao_beneficiarios`, a primeira run carrega o arquivo atual
da ANS (série mensal desde 2017, cerca de 500 mil linhas, menos de um minuto).
Depois ela confere todo dia e só recarrega quando a ANS publica uma
competência nova.

### Consultar o resultado

A `gold.fct_operadora_trimestre` tem uma linha por Unimed e trimestre: receita
(conta 311), custo assistencial (41), sinistralidade no trimestre e nos últimos
12 meses, beneficiários médico-hospitalares e receita e custo por beneficiário
por mês. Os dados da operadora vêm da `gold.dim_operadoras`, pela
`operadora_sk`: ela inclui as Unimed já canceladas, com a situação (ativa ou
cancelada) e o motivo do descredenciamento válidos em cada período.

Linhas fora de uma regra de negócio são publicadas, com
`tem_inconsistencia = true` e uma coluna por regra. A
`gold.inconsistencias` traz uma linha por ocorrência, com o tipo e o detalhe:
contas 311 e 41 que não fecham com as filhas, sinistralidade fora de 20% a
150%, variação atípica da receita por beneficiário, receita ou custo não
positivo, trimestre sem beneficiários, contabilidade publicada depois do
descredenciamento e operadora com contabilidade sem cadastro. Os limites ficam em `vars` no `dbt/dbt_project.yml`.

```bash
docker compose exec postgres-dw psql -U ans -d ans -c "
  select d.razao_social, f.trimestre, f.sinistralidade_12m, f.custo_por_beneficiario_mes
  from gold.fct_operadora_trimestre f
  join gold.dim_operadoras d using (operadora_sk)
  where f.trimestre = '2026-07-01'
  order by f.receita desc nulls last
  limit 10"
```

### Frescor das fontes e documentação do dbt

A `transformacao_dbt` roda o `dbt source freshness` antes dos modelos e o
`dbt docs generate` depois de todos. Fonte atrasada deixa a task de frescor
vermelha, mas não impede a transformação. É o esperado até a primeira carga de
cada fonte. O resultado fica em
`dbt/target/sources.json` e o site da documentação em `dbt/target/index.html`
(o catálogo é o `catalog.json`, na mesma pasta; `dbt/target/` está fora do
git). Para ver o site, no host da pilha:

```bash
python3 -m http.server 8081 --directory dbt/target
```

### Testes do código das DAGs

```bash
docker compose exec airflow-worker python -m unittest discover -s /opt/airflow/tests
```

Os testes de idempotência carregam cada fonte duas vezes num banco descartável
(`ans_teste`), criado e apagado pelo próprio teste no `postgres-dw`; o DW
precisa estar no ar.

Falhas e novas tentativas das tasks ficam registradas em `meta.execucoes`:

```bash
docker compose exec postgres-dw psql -U ans -d ans -c "
  select registrado_em, dag_id, task_id, tentativa, estado, erro
  from meta.execucoes order by registrado_em desc limit 20"
```

### Parar

```bash
docker compose down
```

Não use `docker compose down -v`: o `-v` apaga os volumes, com os dados dos
bancos.

## Estrutura do repositório

```
dags/                 DAGs e módulos de carga de cada fonte
dbt/                  modelos, snapshot, plano de contas e testes de dados
docker/               imagem do Airflow e DDL do banco do projeto
docs/decisoes.md      relato das decisões
docs/evidencias/      prints do pipeline rodando
tests/                testes em Python das cargas e dos callbacks
docker-compose.yaml   todos os serviços
```

# pipeline-ans-saude

Pipeline de dados sobre os dados abertos da ANS (Agência Nacional de Saúde
Suplementar), orquestrado com Apache Airflow e transformado com dbt.

> Em construção. Documentação completa (problema, arquitetura, decisões) a
> caminho.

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

Linhas que quebram uma regra de negócio são publicadas, com
`tem_inconsistencia = true` e uma coluna por regra. A
`gold.inconsistencias` traz uma linha por problema, com o tipo e o detalhe:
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
  order by f.sinistralidade_12m desc nulls last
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

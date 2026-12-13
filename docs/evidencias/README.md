# Evidências

Registro visual do pipeline funcionando, na ordem em que cada parte foi
construída. Serve de apoio à documentação e ao pitch.

## 1. Infraestrutura

### 01. Serviços do compose saudáveis

![docker compose ps com todos os serviços healthy](01-compose-healthy.png)

`docker compose ps` com os oito serviços em `healthy`:

- Airflow 3.4.0 com CeleryExecutor: `airflow-apiserver` (UI e API na porta
  8080), `airflow-scheduler`, `airflow-dag-processor`, `airflow-worker` e
  `airflow-triggerer`;
- `redis`, a fila do Celery;
- `postgres`, o banco de metadados do Airflow;
- `postgres-dw`, o banco de dados do projeto (`ans`), separado do metadado
  e exposto na porta 5433 para consulta externa.

### 02. Interface do Airflow 3 sem DAGs

![UI do Airflow 3.4.0 com a lista de DAGs vazia](02-ui-sem-dags.png)

Interface do Airflow 3.4.0 em `http://localhost:8080`, autenticada, com a
lista de DAGs vazia: as DAGs de exemplo foram desligadas
(`AIRFLOW__CORE__LOAD_EXAMPLES: 'false'`), então só vão aparecer as DAGs do
projeto. O menu lateral já mostra **Assets**, o agendamento orientado a dados
do Airflow 3 que o pipeline vai usar.

### 03. Imagem própria com versões fixadas

![docker compose ps com a imagem própria e versões fixadas](03-imagem-propria-healthy.png)

Os serviços do Airflow rodam a imagem construída a partir de
`docker/Dockerfile` (Airflow 3.4.0 + Astronomer Cosmos 1.16.0 + dbt em venv
separado em `/home/airflow/dbt_venv`), a mesma imagem em todos os serviços.
Postgres e Redis com versão exata (`postgres:16.15`, `redis:7.2.17-bookworm`).
Dentro do worker, `/home/airflow/dbt_venv/bin/dbt --version` confirma `dbt-core 1.12.8` e
`dbt-postgres 1.11.0`: sem fixar o `dbt-core`, o pip tinha instalado um beta
(`1.13.0-b1`).

## 2. Ingestão do cadastro de operadoras

### 04. Primeira execução da DAG `ingestao_cadop`

![Visão geral da DAG ingestao_cadop com a primeira run concluída](04-cadop-primeira-run.png)

Agenda diária às 08:00 (horário de Brasília) e próxima execução já marcada
para o dia seguinte. A run de 13/12 terminou com sucesso, mas levou 10 min
16 s: a primeira tentativa de `carregar_bronze` falhou (conexão do psycopg 3
usada com uma função do psycopg2), a segunda ainda rodou o código antigo e a
terceira, já com a correção, gravou as 1.099 operadoras em `bronze.cadop`. O
intervalo de 5 minutos entre as tentativas é o `retry_delay` da DAG. As
tasks em si levaram 8,8 s (download) e 0,7 s (carga).

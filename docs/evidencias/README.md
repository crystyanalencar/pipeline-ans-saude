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

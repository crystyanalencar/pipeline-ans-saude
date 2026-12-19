"""Transformação dbt (silver, snapshot e gold) disparada pela carga da bronze.

O Cosmos lê o projeto dbt e cria uma task por modelo e por snapshot, com os
testes de cada modelo logo depois dele: se um teste falha, o que depende
daquele modelo não roda. A DAG não tem horário; roda quando a ingestão marca
a bronze como atualizada.

Antes dos modelos roda o `dbt source freshness` e, depois de todos, o
`dbt docs generate`. Os dois não são modelos, então ficam fora do Cosmos, em
BashOperator, ligados às pontas do grafo que ele monta.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.task.trigger_rule import TriggerRule
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig

from alertas import registrar_falha, registrar_nova_tentativa
from assets import (
    BRONZE_BENEFICIARIOS,
    BRONZE_CADOP,
    BRONZE_CADOP_CANCELADAS,
    BRONZE_CONTABIL,
)

DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
# Mesmo projeto e perfil que o Cosmos usa. Rodam direto em DBT_DIR (e não numa
# cópia temporária, como o Cosmos), para gravar o resultado em dbt/target/.
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

with DbtDag(
    dag_id="transformacao_dbt",
    project_config=ProjectConfig(DBT_DIR),
    profile_config=ProfileConfig(
        profile_name="ans",
        target_name="dev",
        profiles_yml_filepath=f"{DBT_DIR}/profiles.yml",
    ),
    # O dbt fica num venv próprio, separado do Python do Airflow.
    execution_config=ExecutionConfig(
        dbt_executable_path=DBT_BIN,
    ),
    # Teste que lê mais de um modelo (ex.: conta da contabilidade no plano de
    # contas) vira task própria, depois de todos eles; sem isso o Cosmos o
    # prende a um só e ele roda antes de o outro terminar.
    render_config=RenderConfig(should_detach_multiple_parents_tests=True),
    # Roda quando qualquer bronze é atualizada: o cadastro (todo dia), as
    # canceladas (lista nova publicada), a contabilidade (trimestre novo ou
    # republicado) ou os beneficiários (mensal).
    schedule=(
        BRONZE_CADOP
        | BRONZE_CADOP_CANCELADAS
        | BRONZE_CONTABIL
        | BRONZE_BENEFICIARIOS
    ),
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    # Uma run por vez: dois assets que chegam juntos disparavam duas runs
    # concorrentes, ambas reconstruindo as mesmas tabelas.
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": registrar_falha,
        "on_retry_callback": registrar_nova_tentativa,
    },
    tags=["ans", "dbt"],
) as transformacao_dbt:
    # Pontas do grafo do Cosmos, lidas antes de criar as tasks abaixo (que
    # também seriam raiz e folha).
    raizes = list(transformacao_dbt.roots)
    folhas = list(transformacao_dbt.leaves)

    # Escreve o resultado em dbt/target/sources.json. Fonte atrasada não pode
    # segurar a transformação: a gold ficaria velha justo quando outra fonte
    # trouxe dado novo. Por isso a task falha (fica vermelha e o erro de
    # freshness aparece no log), mas as raízes do Cosmos rodam com `all_done`.
    freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_BIN} source freshness {DBT_ARGS}",
        # Fonte atrasada continua atrasada dois minutos depois: tentar de novo
        # só seguraria os modelos.
        retries=0,
    )
    freshness >> raizes
    for raiz in raizes:
        raiz.trigger_rule = TriggerRule.ALL_DONE

    # Depois dos modelos e dos testes, para o catálogo refletir o que acabou
    # de ser publicado. O site estático fica em dbt/target/ (fora do git).
    docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=f"{DBT_BIN} docs generate {DBT_ARGS}",
    )
    folhas >> docs

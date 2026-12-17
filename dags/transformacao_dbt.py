"""Transformação dbt (silver, snapshot e gold) disparada pela carga da bronze.

O Cosmos lê o projeto dbt e cria uma task por modelo e por snapshot, com os
testes de cada modelo logo depois dele: se um teste falha, o que depende
daquele modelo não roda. A DAG não tem horário; roda quando a ingestão marca
a bronze como atualizada.
"""

from __future__ import annotations

from datetime import datetime, timezone

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig

from assets import (
    BRONZE_BENEFICIARIOS,
    BRONZE_CADOP,
    BRONZE_CADOP_CANCELADAS,
    BRONZE_CONTABIL,
)

DBT_DIR = "/opt/airflow/dbt"

transformacao_dbt = DbtDag(
    dag_id="transformacao_dbt",
    project_config=ProjectConfig(DBT_DIR),
    profile_config=ProfileConfig(
        profile_name="ans",
        target_name="dev",
        profiles_yml_filepath=f"{DBT_DIR}/profiles.yml",
    ),
    # O dbt fica num venv próprio, separado do Python do Airflow.
    execution_config=ExecutionConfig(
        dbt_executable_path="/home/airflow/dbt_venv/bin/dbt",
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
    default_args={"retries": 1},
    tags=["ans", "dbt"],
)

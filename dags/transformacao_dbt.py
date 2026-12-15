"""Transformação dbt (silver, snapshot e gold) disparada pela carga da bronze.

O Cosmos lê o projeto dbt e cria uma task por modelo e por snapshot, com os
testes de cada modelo logo depois dele: se um teste falha, o que depende
daquele modelo não roda. A DAG não tem horário; roda quando a ingestão marca
a bronze como atualizada.
"""

from __future__ import annotations

from datetime import datetime, timezone

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig

from assets import BRONZE_CADOP, BRONZE_CONTABIL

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
    # Roda quando qualquer bronze é atualizada: o cadastro (todo dia) ou a
    # contabilidade (trimestre novo ou republicado).
    schedule=(BRONZE_CADOP | BRONZE_CONTABIL),
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args={"retries": 1},
    tags=["ans", "dbt"],
)

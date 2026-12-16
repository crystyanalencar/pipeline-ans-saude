"""Ingestão dos beneficiários por operadora na camada bronze.

A ANS reescreve o arquivo uma vez por mês, sem data fixa. A DAG roda todo dia,
compara a data de publicação (Last-Modified) com a gravada na bronze e só
baixa e carrega quando o arquivo mudou; nos outros dias as tasks seguintes
ficam como skipped e a transformação não é disparada.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable

import beneficiarios
from assets import BRONZE_BENEFICIARIOS

FUSO = ZoneInfo("America/Sao_Paulo")


@dag(
    dag_id="ingestao_beneficiarios",
    schedule=CronTriggerTimetable("30 8 * * *", timezone="America/Sao_Paulo"),
    start_date=datetime(2026, 12, 1, tzinfo=FUSO),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["ans", "bronze", "beneficiarios"],
)
def ingestao_beneficiarios():

    @task.short_circuit
    def arquivo_mudou() -> bool:
        return beneficiarios.precisa_carregar(
            beneficiarios.publicacao_gravada(), beneficiarios.publicado_em()
        )

    @task
    def baixar() -> dict:
        return beneficiarios.baixar()

    # Marca a bronze de beneficiários como atualizada; dispara a
    # transformacao_dbt.
    @task(outlets=[BRONZE_BENEFICIARIOS])
    def carregar_bronze(arquivo: dict) -> int:
        return beneficiarios.carregar(arquivo)

    arquivo = baixar()
    arquivo_mudou() >> arquivo
    carregar_bronze(arquivo)


ingestao_beneficiarios()

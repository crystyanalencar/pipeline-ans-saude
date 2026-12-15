"""Ingestão trimestral das demonstrações contábeis da ANS na camada bronze.

Uma run por trimestre, criada no 1º dia do trimestre seguinte. A ANS publica
o arquivo com 2 a 3 meses de atraso e sem data fixa, então a primeira task é
um sensor que confere todo dia se o arquivo já existe, liberando o worker
entre uma conferência e outra. O histórico desde 2017 vem por backfill (ver
README); republicações são tratadas pela revisao_contabil.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow.sdk import PokeReturnValue, dag, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

import contabil
from assets import BRONZE_CONTABIL


def trimestre_desta_run() -> date:
    contexto = get_current_context()
    return contabil.trimestre_da_run(contexto["dag_run"].run_after)


@dag(
    dag_id="ingestao_contabil",
    schedule=CronTriggerTimetable("0 8 1 1,4,7,10 *", timezone="America/Sao_Paulo"),
    start_date=datetime(2017, 4, 1, 8, tzinfo=contabil.FUSO),
    catchup=False,
    max_active_runs=2,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["ans", "bronze", "contabil"],
)
def ingestao_contabil():

    # Atraso observado de 69 a 78 dias depois do fim do trimestre; 120 dias
    # sem arquivo é sinal de que algo mudou na fonte, e a run fica vermelha.
    @task.sensor(
        poke_interval=timedelta(days=1),
        timeout=timedelta(days=120),
        mode="reschedule",
    )
    def aguardar_arquivo() -> PokeReturnValue:
        trimestre = trimestre_desta_run()
        publicado = contabil.publicado_em(contabil.url_do_trimestre(trimestre))
        return PokeReturnValue(
            is_done=publicado is not None, xcom_value=trimestre.isoformat()
        )

    @task
    def baixar(trimestre: str) -> dict:
        return contabil.baixar_trimestre(date.fromisoformat(trimestre))

    # Marca a bronze da contabilidade como atualizada; dispara a
    # transformacao_dbt.
    @task(outlets=[BRONZE_CONTABIL])
    def carregar_bronze(arquivo: dict) -> int:
        return contabil.carregar_trimestre(arquivo)

    carregar_bronze(baixar(aguardar_arquivo()))


ingestao_contabil()

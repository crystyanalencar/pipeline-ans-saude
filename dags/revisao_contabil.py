"""Revisão semanal de trimestres republicados pela ANS.

A ANS às vezes republica um trimestre corrigido, com o mesmo nome de
arquivo. Toda segunda, esta DAG compara a data de publicação (Last-Modified)
de cada trimestre já carregado com a gravada na bronze e recarrega só os que
mudaram, uma task por trimestre (dynamic task mapping). Sem republicação,
nenhuma task é criada e a run termina verde.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.trigger import CronTriggerTimetable

import contabil
from assets import BRONZE_CONTABIL


@dag(
    dag_id="revisao_contabil",
    schedule=CronTriggerTimetable("0 9 * * 1", timezone="America/Sao_Paulo"),
    start_date=datetime(2026, 12, 1, tzinfo=contabil.FUSO),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["ans", "bronze", "contabil"],
)
def revisao_contabil():

    @task
    def republicados() -> list[str]:
        gravado = contabil.publicacoes_gravadas()
        publicado = {}
        for trimestre in gravado:
            data = contabil.publicado_em(
                contabil.url_do_trimestre(date.fromisoformat(trimestre))
            )
            if data is not None:
                publicado[trimestre] = data
        return contabil.comparar(gravado, publicado)

    # Marca a bronze da contabilidade como atualizada só quando algum
    # trimestre foi recarregado; dispara a transformacao_dbt.
    @task(outlets=[BRONZE_CONTABIL], max_active_tis_per_dagrun=2)
    def recarregar(trimestre: str) -> int:
        arquivo = contabil.baixar_trimestre(date.fromisoformat(trimestre))
        return contabil.carregar_trimestre(arquivo)

    recarregar.expand(trimestre=republicados())


revisao_contabil()

"""Registro de falhas e novas tentativas das tasks em meta.execucoes, no DW.

Sem serviço externo de alerta, a tabela é o lugar único para saber o que
falhou, quando e com qual erro, consultável por SQL junto com os dados. Os
callbacks rodam no processo da task, depois do erro: uma falha ao registrar
(DW fora do ar, por exemplo) vai para o log e nunca substitui o erro original.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

# Limite do texto do erro guardado; o traceback inteiro continua no log da task.
TAMANHO_MAXIMO_ERRO = 2000


def linha_de_execucao(contexto: dict, estado: str) -> tuple:
    """Monta a linha de meta.execucoes a partir do contexto da task."""
    ti = contexto["ti"]
    erro = contexto.get("exception")
    texto = f"{type(erro).__name__}: {erro}"[:TAMANHO_MAXIMO_ERRO] if erro else None
    return (ti.dag_id, ti.task_id, ti.run_id, ti.map_index, ti.try_number, estado, texto)


def registrar(contexto: dict, estado: str) -> None:
    try:
        PostgresHook(postgres_conn_id="ans_dw").run(
            "INSERT INTO meta.execucoes "
            "(dag_id, task_id, run_id, map_index, tentativa, estado, erro) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            parameters=linha_de_execucao(contexto, estado),
        )
    except Exception:
        log.exception("Não foi possível registrar a execução em meta.execucoes")


def registrar_falha(contexto: dict) -> None:
    registrar(contexto, "falhou")


def registrar_nova_tentativa(contexto: dict) -> None:
    registrar(contexto, "nova_tentativa")


# Padrão das DAGs de ingestão. A espera entre tentativas dobra a cada uma (5,
# 10, 20 min), o que cobre instabilidade passageira do site da ANS sem
# insistir em sequência. O execution_timeout impede que um download travado
# segure o worker indefinidamente; a maior carga (um trimestre da
# contabilidade) leva poucos minutos.
ARGS_INGESTAO = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": registrar_falha,
    "on_retry_callback": registrar_nova_tentativa,
}

"""Testes da montagem da linha de meta.execucoes a partir do contexto."""

import sys
import unittest
from types import SimpleNamespace

sys.path.insert(0, "/opt/airflow/dags")

import alertas  # noqa: E402


def contexto(exception=None):
    ti = SimpleNamespace(
        dag_id="ingestao_cadop",
        task_id="baixar",
        run_id="scheduled__2026-12-17T11:00:00+00:00",
        map_index=-1,
        try_number=2,
    )
    return {"ti": ti, "exception": exception}


class LinhaDeExecucao(unittest.TestCase):
    def test_campos_da_task(self):
        linha = alertas.linha_de_execucao(contexto(ValueError("sem foto")), "falhou")
        self.assertEqual(
            linha,
            (
                "ingestao_cadop",
                "baixar",
                "scheduled__2026-12-17T11:00:00+00:00",
                -1,
                2,
                "falhou",
                "ValueError: sem foto",
            ),
        )

    def test_sem_excecao(self):
        # Timeout e sinal externo chegam ao callback sem exceção no contexto.
        linha = alertas.linha_de_execucao(contexto(), "nova_tentativa")
        self.assertIsNone(linha[-1])

    def test_erro_longo_truncado(self):
        linha = alertas.linha_de_execucao(contexto(ValueError("x" * 5000)), "falhou")
        self.assertEqual(len(linha[-1]), alertas.TAMANHO_MAXIMO_ERRO)


class Padrao(unittest.TestCase):
    def test_callbacks_ligados(self):
        self.assertIs(alertas.ARGS_INGESTAO["on_failure_callback"], alertas.registrar_falha)
        self.assertIs(
            alertas.ARGS_INGESTAO["on_retry_callback"], alertas.registrar_nova_tentativa
        )


if __name__ == "__main__":
    unittest.main()

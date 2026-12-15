"""Testes da comparação usada pela revisao_contabil (função pura)."""

import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/dags")

import contabil  # noqa: E402


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


class Republicados(unittest.TestCase):
    def test_republicados(self):
        gravado = {
            "2026-04-01": utc(2026, 9, 16, 13),
            "2026-07-01": utc(2026, 12, 8, 13),
        }
        publicado = {
            "2026-04-01": utc(2026, 9, 16, 13),   # igual: não recarrega
            "2026-07-01": utc(2026, 12, 20, 9),   # mais novo: recarrega
            "2026-10-01": utc(2027, 3, 10, 9),    # novo trimestre: é da ingestão
        }
        self.assertEqual(contabil.comparar(gravado, publicado), ["2026-07-01"])

    def test_publicado_mais_antigo_nao_recarrega(self):
        gravado = {"2026-07-01": utc(2026, 12, 8, 13)}
        publicado = {"2026-07-01": utc(2026, 12, 1, 13)}
        self.assertEqual(contabil.comparar(gravado, publicado), [])

    def test_trimestre_sumiu_da_fonte_nao_recarrega(self):
        gravado = {"2026-07-01": utc(2026, 12, 8, 13)}
        self.assertEqual(contabil.comparar(gravado, {}), [])

    def test_resultado_em_ordem(self):
        gravado = {"2026-07-01": utc(2026, 1, 1), "2017-01-01": utc(2020, 1, 1)}
        publicado = {"2026-07-01": utc(2026, 2, 1), "2017-01-01": utc(2020, 2, 1)}
        self.assertEqual(
            contabil.comparar(gravado, publicado), ["2017-01-01", "2026-07-01"]
        )


if __name__ == "__main__":
    unittest.main()

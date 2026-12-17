"""Testes das funções puras da ingestão de operadoras canceladas."""

import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/dags")

import canceladas  # noqa: E402


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


class PrecisaCarregar(unittest.TestCase):
    def test_primeira_carga(self):
        self.assertTrue(canceladas.precisa_carregar(None, utc(2026, 12, 16)))

    def test_arquivo_novo(self):
        self.assertTrue(
            canceladas.precisa_carregar(utc(2026, 12, 16), utc(2026, 12, 17))
        )

    def test_mesmo_arquivo(self):
        self.assertFalse(
            canceladas.precisa_carregar(utc(2026, 12, 16), utc(2026, 12, 16))
        )


class Cabecalho(unittest.TestCase):
    def test_cabecalho_esperado(self):
        canceladas.conferir_cabecalho(list(canceladas.COLUNAS))

    def test_layout_das_ativas_falha(self):
        # Sem as duas colunas do descredenciamento é o arquivo das ativas.
        with self.assertRaises(ValueError):
            canceladas.conferir_cabecalho(canceladas.COLUNAS[:-2])

    def test_ordem_trocada_falha(self):
        trocado = list(reversed(canceladas.COLUNAS))
        with self.assertRaises(ValueError):
            canceladas.conferir_cabecalho(trocado)


if __name__ == "__main__":
    unittest.main()

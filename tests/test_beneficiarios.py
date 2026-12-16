"""Testes das funções puras da ingestão de beneficiários."""

import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/dags")

import beneficiarios  # noqa: E402


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


class PrecisaCarregar(unittest.TestCase):
    def test_primeira_carga(self):
        self.assertTrue(beneficiarios.precisa_carregar(None, utc(2026, 11, 8)))

    def test_arquivo_novo(self):
        self.assertTrue(
            beneficiarios.precisa_carregar(utc(2026, 11, 8), utc(2026, 12, 8))
        )

    def test_mesmo_arquivo(self):
        self.assertFalse(
            beneficiarios.precisa_carregar(utc(2026, 11, 8), utc(2026, 11, 8))
        )


class Cabecalho(unittest.TestCase):
    def test_cabecalho_esperado(self):
        beneficiarios.conferir_cabecalho(list(beneficiarios.COLUNAS))

    def test_coluna_nova_falha(self):
        with self.assertRaises(ValueError):
            beneficiarios.conferir_cabecalho(beneficiarios.COLUNAS + ["UF"])

    def test_ordem_trocada_falha(self):
        trocado = list(reversed(beneficiarios.COLUNAS))
        with self.assertRaises(ValueError):
            beneficiarios.conferir_cabecalho(trocado)


if __name__ == "__main__":
    unittest.main()

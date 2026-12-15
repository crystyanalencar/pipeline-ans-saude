"""Testes das funções puras de dags/contabil.py (sem rede nem banco).

Rodar dentro do container:
    docker compose exec airflow-worker python -m unittest discover -s /opt/airflow/tests
"""

import sys
import unittest
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

sys.path.insert(0, "/opt/airflow/dags")

import contabil  # noqa: E402

SP = ZoneInfo("America/Sao_Paulo")
BASE = "https://dadosabertos.ans.gov.br/FTP/PDA/demonstracoes_contabeis"


class TrimestreDaRun(unittest.TestCase):
    def test_trimestre_da_run(self):
        # Run agendada no 1º dia do trimestre carrega o trimestre anterior.
        self.assertEqual(
            contabil.trimestre_da_run(datetime(2017, 4, 1, 8, tzinfo=SP)),
            date(2017, 1, 1),
        )
        self.assertEqual(
            contabil.trimestre_da_run(datetime(2027, 1, 1, 8, tzinfo=SP)),
            date(2026, 10, 1),
        )
        # Run manual no meio do trimestre: o último trimestre fechado.
        self.assertEqual(
            contabil.trimestre_da_run(datetime(2026, 12, 15, 12, tzinfo=timezone.utc)),
            date(2026, 7, 1),
        )

    def test_trimestre_usa_fuso_de_brasilia(self):
        # 02:00 UTC de 01/01/2027 ainda é 31/12/2026 em Brasília (4º trimestre).
        self.assertEqual(
            contabil.trimestre_da_run(datetime(2027, 1, 1, 2, tzinfo=timezone.utc)),
            date(2026, 7, 1),
        )


class UrlDoTrimestre(unittest.TestCase):
    def test_url_do_trimestre(self):
        self.assertEqual(
            contabil.url_do_trimestre(date(2026, 7, 1)), f"{BASE}/2026/3T2026.zip"
        )
        self.assertEqual(
            contabil.url_do_trimestre(date(2017, 1, 1)), f"{BASE}/2017/1T2017.zip"
        )

    def test_url_do_3t2017_tem_nome_proprio(self):
        self.assertEqual(
            contabil.url_do_trimestre(date(2017, 7, 1)), f"{BASE}/2017/3-Trimestre.zip"
        )


class Cabecalho(unittest.TestCase):
    REAIS = [
        ["DATA", "REG_ANS", "CD_CONTA_CONTABIL", "DESCRICAO", "VL_SALDO_FINAL"],
        ["DATA", "REG_ANS", "CD_CONTA_CONTABIL", "DESCRICAO", "VL_SALDO_FINAL", "DT_CARGA"],
        ["DATA", "REG_ANS", "CD_CONTA_CONTABIL", "DESCRICAO",
         "VL_SALDO_INICIAL", "VL_SALDO_FINAL"],
    ]

    def test_cabecalhos_reais_passam(self):
        for cabecalho in self.REAIS:
            contabil.conferir_cabecalho(cabecalho)

    def test_cabecalho_desconhecido_falha(self):
        with self.assertRaises(ValueError):
            contabil.conferir_cabecalho(self.REAIS[0] + ["NOVA"])

    def test_cabecalho_sem_coluna_obrigatoria_falha(self):
        with self.assertRaises(ValueError):
            contabil.conferir_cabecalho(["DATA", "REG_ANS", "CD_CONTA_CONTABIL"])


class Decodificar(unittest.TestCase):
    def test_decodifica_latin1_e_utf8(self):
        texto = "Localização"
        self.assertEqual(contabil.decodificar(texto.encode("utf-8")), texto)
        self.assertEqual(contabil.decodificar(texto.encode("latin-1")), texto)


if __name__ == "__main__":
    unittest.main()

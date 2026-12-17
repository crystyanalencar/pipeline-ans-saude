"""Testes de idempotência das cargas da bronze, contra um Postgres de verdade.

Carregar o mesmo arquivo duas vezes (retry, reexecução manual, backfill) tem
que deixar a tabela idêntica à da primeira carga. Os testes criam o database
`ans_teste` no mesmo servidor do DW, aplicam o DDL da bronze nele e o derrubam
no fim; o database `ans` nunca é aberto para escrita.

Rodar dentro do container (precisa do DW no ar e de docker/postgres-dw/init
visível em /opt/airflow/docker/postgres-dw/init):
    docker compose exec airflow-worker python -m unittest discover -s /opt/airflow/tests
"""

import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import psycopg
from psycopg import sql

sys.path.insert(0, "/opt/airflow/dags")

import beneficiarios  # noqa: E402
import cadop  # noqa: E402
import canceladas  # noqa: E402
import contabil  # noqa: E402

DADOS = Path(__file__).parent / "dados"
DDL = Path(__file__).parent.parent / "docker" / "postgres-dw" / "init" / "01-bronze.sql"
BANCO_TESTE = "ans_teste"
PUBLICADO = "2026-12-01T09:00:00+00:00"


def uri_do_banco(uri: str, banco: str) -> str:
    partes = urlsplit(uri)
    return urlunsplit(partes._replace(path=f"/{banco}"))


def impressao(conexao, tabela: str, onde: str = "true") -> tuple[int, str]:
    """Contagem e hash das colunas de negócio da tabela.

    _carregado_em fica de fora porque muda a cada carga por definição; todas
    as outras colunas, inclusive as de controle (_data_carga, _publicado_em),
    entram no hash.
    """
    esquema, nome = tabela.split(".")
    colunas = [
        linha[0]
        for linha in conexao.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s "
            "AND column_name <> '_carregado_em' ORDER BY ordinal_position",
            (esquema, nome),
        )
    ]
    lista = sql.SQL(", ").join(sql.Identifier(c) for c in colunas)
    consulta = sql.SQL(
        "SELECT count(*), md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) "
        "FROM (SELECT {} FROM {}.{} WHERE " + onde + ") t"
    ).format(lista, sql.Identifier(esquema), sql.Identifier(nome))
    return conexao.execute(consulta).fetchone()


class IdempotenciaDaBronze(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.uri_original = os.environ["AIRFLOW_CONN_ANS_DW"]
        # O CREATE DATABASE só pode rodar fora de transação.
        with psycopg.connect(
            uri_do_banco(cls.uri_original, "postgres"), autocommit=True
        ) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                    sql.Identifier(BANCO_TESTE)
                )
            )
            admin.execute(
                sql.SQL("CREATE DATABASE {}").format(sql.Identifier(BANCO_TESTE))
            )
        cls.uri_teste = uri_do_banco(cls.uri_original, BANCO_TESTE)
        with psycopg.connect(cls.uri_teste, autocommit=True) as conexao:
            conexao.execute(DDL.read_text(encoding="utf-8"))
        # O PostgresHook lê a conexão da variável de ambiente na hora de abrir.
        os.environ["AIRFLOW_CONN_ANS_DW"] = cls.uri_teste

    @classmethod
    def tearDownClass(cls):
        os.environ["AIRFLOW_CONN_ANS_DW"] = cls.uri_original
        with psycopg.connect(
            uri_do_banco(cls.uri_original, "postgres"), autocommit=True
        ) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                    sql.Identifier(BANCO_TESTE)
                )
            )

    def setUp(self):
        self.conexao = psycopg.connect(self.uri_teste, autocommit=True)
        self.addCleanup(self.conexao.close)
        self.conexao.execute(
            "TRUNCATE bronze.cadop, bronze.cadop_canceladas, "
            "bronze.beneficiarios, bronze.contabil, bronze.contabil_cargas"
        )

    def carregar_duas_vezes(self, carregar, tabelas):
        """Chama a carga duas vezes e devolve a impressão de cada tabela
        depois da primeira e depois da segunda."""
        carregar()
        primeira = {t: impressao(self.conexao, t) for t in tabelas}
        carregar()
        segunda = {t: impressao(self.conexao, t) for t in tabelas}
        return primeira, segunda

    def afirmar_idempotente(self, primeira, segunda, linhas):
        for tabela in primeira:
            with self.subTest(tabela=tabela):
                self.assertEqual(primeira[tabela], segunda[tabela])
        self.assertEqual(primeira[next(iter(primeira))][0], linhas)

    def test_cadop(self):
        arquivo = {
            "caminho": str(DADOS / "cadop_dia1.csv"),
            "data_carga": "2026-12-16",
        }
        primeira, segunda = self.carregar_duas_vezes(
            lambda: cadop.carregar(arquivo), ["bronze.cadop"]
        )
        self.afirmar_idempotente(primeira, segunda, 3)

    def test_cadop_dias_diferentes_sao_fotos_separadas(self):
        dia1 = {"caminho": str(DADOS / "cadop_dia1.csv"), "data_carga": "2026-12-16"}
        dia2 = {"caminho": str(DADOS / "cadop_dia2.csv"), "data_carga": "2026-12-17"}
        foto1 = "_data_carga = '2026-12-16'"
        foto2 = "_data_carga = '2026-12-17'"

        cadop.carregar(dia1)
        so_dia1 = impressao(self.conexao, "bronze.cadop", foto1)

        cadop.carregar(dia2)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto1), so_dia1)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto2)[0], 2)
        self.assertEqual(impressao(self.conexao, "bronze.cadop")[0], 5)

        # Recarregar uma foto não mexe na outra, e a foto recarregada volta
        # idêntica.
        so_dia2 = impressao(self.conexao, "bronze.cadop", foto2)
        cadop.carregar(dia1)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto1), so_dia1)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto2), so_dia2)
        cadop.carregar(dia2)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto1), so_dia1)
        self.assertEqual(impressao(self.conexao, "bronze.cadop", foto2), so_dia2)
        self.assertEqual(impressao(self.conexao, "bronze.cadop")[0], 5)

    def test_canceladas(self):
        arquivo = {
            "caminho": str(DADOS / "canceladas.csv"),
            "publicado_em": PUBLICADO,
        }
        primeira, segunda = self.carregar_duas_vezes(
            lambda: canceladas.carregar(arquivo), ["bronze.cadop_canceladas"]
        )
        self.afirmar_idempotente(primeira, segunda, 3)

    def test_beneficiarios(self):
        arquivo = {
            "caminho": str(DADOS / "beneficiarios.csv"),
            "publicado_em": PUBLICADO,
        }
        primeira, segunda = self.carregar_duas_vezes(
            lambda: beneficiarios.carregar(arquivo), ["bronze.beneficiarios"]
        )
        self.afirmar_idempotente(primeira, segunda, 4)

    def test_contabil(self):
        # A carga lê um zip; ele é montado aqui a partir do CSV de fixture
        # para não versionar binário. O controle de cargas entra na conferência
        # porque é gravado na mesma transação.
        with tempfile.TemporaryDirectory() as pasta:
            caminho = Path(pasta) / "3T2026.zip"
            with zipfile.ZipFile(caminho, "w") as zf:
                zf.write(DADOS / "contabil.csv", "3T2026.csv")
            arquivo = {
                "caminho": str(caminho),
                "trimestre": "2026-07-01",
                "publicado_em": PUBLICADO,
            }
            primeira, segunda = self.carregar_duas_vezes(
                lambda: contabil.carregar_trimestre(arquivo),
                ["bronze.contabil", "bronze.contabil_cargas"],
            )
        self.afirmar_idempotente(primeira, segunda, 4)
        self.assertEqual(segunda["bronze.contabil_cargas"][0], 1)


if __name__ == "__main__":
    unittest.main()

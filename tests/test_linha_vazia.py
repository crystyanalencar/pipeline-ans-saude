"""Linhas sem nenhum valor (só separadores) ficam fora da carga.

O 2T2018 da ANS traz 155 mil linhas ';;;;' com a quantidade certa de
colunas; sem esse filtro elas entravam na bronze como linhas em branco.
"""

import sys
import unittest

sys.path.insert(0, "/opt/airflow/dags")

import contabil  # noqa: E402


class LinhaVazia(unittest.TestCase):
    def test_linha_so_com_separadores_e_vazia(self):
        self.assertTrue(contabil.linha_vazia(["", "", "", "", ""]))
        self.assertTrue(contabil.linha_vazia([" ", "", "  ", "", ""]))
        self.assertTrue(contabil.linha_vazia([]))

    def test_linha_com_valor_nao_e_vazia(self):
        self.assertFalse(
            contabil.linha_vazia(["01/04/2018", "27", "1", "ATIVO", "10,00"])
        )
        self.assertFalse(contabil.linha_vazia(["", "", "", "", "0"]))


if __name__ == "__main__":
    unittest.main()

"""Carga do cadastro de operadoras ativas na bronze.

Fica fora da DAG para poder ser importada nos testes: a DAG só baixa o arquivo
e chama carregar().
"""

from __future__ import annotations

import csv

from airflow.providers.postgres.hooks.postgres import PostgresHook

# Cabeçalho esperado, na ordem do arquivo. Se a ANS mudar o layout, a carga
# falha em vez de gravar colunas trocadas.
COLUNAS = [
    "REGISTRO_OPERADORA", "CNPJ", "RAZAO_SOCIAL", "NOME_FANTASIA",
    "MODALIDADE", "LOGRADOURO", "NUMERO", "COMPLEMENTO", "BAIRRO", "CIDADE",
    "UF", "CEP", "DDD", "TELEFONE", "FAX", "ENDERECO_ELETRONICO",
    "REPRESENTANTE", "CARGO_REPRESENTANTE", "REGIAO_DE_COMERCIALIZACAO",
    "DATA_REGISTRO_ANS",
]


def conferir_cabecalho(cabecalho: list[str]) -> None:
    """Falha se o cabeçalho não for o esperado (layout novo ou resposta que
    não é o CSV, como uma página de manutenção)."""
    if cabecalho != COLUNAS:
        raise ValueError(f"Layout do cadop mudou: {cabecalho}")


def carregar(arquivo: dict) -> int:
    """Grava a foto do dia em bronze.cadop, substituindo a do mesmo dia."""
    with open(arquivo["caminho"], encoding="utf-8", newline="") as f:
        leitor = csv.reader(f, delimiter=";")
        conferir_cabecalho(next(leitor))
        linhas = []
        for linha in leitor:
            if not linha:
                continue  # linha em branco, comum no fim do arquivo
            if len(linha) != len(COLUNAS):
                raise ValueError(
                    f"Linha {leitor.line_num} com {len(linha)} colunas; "
                    f"esperadas {len(COLUNAS)}."
                )
            linhas.append(linha + [arquivo["data_carga"]])
    if not linhas:
        raise ValueError("Relatorio_cadop.csv veio sem operadoras.")

    colunas_sql = [c.lower() for c in COLUNAS]

    conexao = PostgresHook(postgres_conn_id="ans_dw").get_conn()
    try:
        # Uma transação só: o DELETE e o INSERT do dia entram juntos ou
        # nenhum entra. Reexecutar o mesmo dia não duplica.
        with conexao, conexao.cursor() as cursor:
            cursor.execute(
                "DELETE FROM bronze.cadop WHERE _data_carga = %s",
                (arquivo["data_carga"],),
            )
            marcadores = ", ".join(["%s"] * (len(colunas_sql) + 1))
            cursor.executemany(
                f"INSERT INTO bronze.cadop "
                f"({', '.join(colunas_sql)}, _data_carga) "
                f"VALUES ({marcadores})",
                linhas,
            )
    finally:
        conexao.close()
    return len(linhas)

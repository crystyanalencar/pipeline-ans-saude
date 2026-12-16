"""Download e carga dos beneficiários por operadora na bronze.

A ANS publica um CSV único (Beneficiarios_operadora_e_carteira.csv) com a série
mensal inteira desde 2017-01, por operadora e tipo de carteira, e o reescreve a
cada competência (coluna ID_CMPT). Os arquivos de competências anteriores não
ficam disponíveis, então a bronze guarda só o arquivo mais recente: cada carga
substitui a anterior inteira.
"""

from __future__ import annotations

import csv
import os
import tempfile
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook

URL = (
    "https://dadosabertos.ans.gov.br/FTP/PDA/"
    "beneficiarios_vinculos_tipo_contratacao_vda/"
    "Beneficiarios_operadora_e_carteira.csv"
)
PASTA = Path("/opt/airflow/data/beneficiarios")

# Cabeçalho esperado, na ordem do arquivo. Layout novo faz a carga falhar em
# vez de gravar colunas trocadas.
COLUNAS = [
    "CD_OPERADORA", "GR_MODALIDADE", "COBERTURA", "VIGENCIA_PLANO",
    "GR_CONTRATACAO", "TIPO_FINANCIAMENTO", "MES", "ID_CMPT", "NR_BENEF",
]


def conferir_cabecalho(cabecalho: list[str]) -> None:
    if cabecalho != COLUNAS:
        raise ValueError(f"Layout dos beneficiários mudou: {cabecalho}")


def publicado_em() -> datetime:
    """Data de publicação (Last-Modified) do arquivo na ANS."""
    resposta = requests.head(URL, timeout=60, allow_redirects=True)
    resposta.raise_for_status()
    return parsedate_to_datetime(resposta.headers["Last-Modified"])


def publicacao_gravada() -> datetime | None:
    """Data de publicação do arquivo que está na bronze, ou None se a tabela
    ainda não existe ou está vazia."""
    hook = PostgresHook(postgres_conn_id="ans_dw")
    existe = hook.get_first("SELECT to_regclass('bronze.beneficiarios')")[0]
    if existe is None:
        return None
    return hook.get_first("SELECT max(_publicado_em) FROM bronze.beneficiarios")[0]


def precisa_carregar(gravado: datetime | None, publicado: datetime) -> bool:
    """Carrega na primeira vez e sempre que a ANS publicar arquivo mais novo
    que o gravado."""
    return gravado is None or publicado > gravado


def baixar() -> dict:
    """Baixa o CSV para data/beneficiarios/ e devolve caminho e publicação."""
    PASTA.mkdir(parents=True, exist_ok=True)
    destino = PASTA / "Beneficiarios_operadora_e_carteira.csv"
    descritor, nome = tempfile.mkstemp(dir=PASTA, suffix=".tmp")
    temporario = Path(nome)
    try:
        with requests.get(URL, timeout=300, stream=True) as resposta:
            resposta.raise_for_status()
            publicado = parsedate_to_datetime(resposta.headers["Last-Modified"])
            with os.fdopen(descritor, "wb") as f:
                for bloco in resposta.iter_content(chunk_size=1 << 20):
                    f.write(bloco)

        # Confere o cabeçalho antes de substituir: uma página de erro ou um
        # layout novo não pode tomar o lugar do arquivo bom já guardado.
        with open(temporario, encoding="utf-8-sig", newline="") as f:
            conferir_cabecalho(next(csv.reader(f, delimiter=";"), []))
        temporario.replace(destino)
    finally:
        temporario.unlink(missing_ok=True)
    return {"caminho": str(destino), "publicado_em": publicado.isoformat()}


def carregar(arquivo: dict) -> int:
    """Substitui bronze.beneficiarios pelo conteúdo do arquivo.

    TRUNCATE e COPY na mesma transação: quem consulta durante a carga vê o
    arquivo anterior inteiro até o COMMIT, e uma falha no meio mantém o
    anterior.
    """
    colunas_sql = [c.lower() for c in COLUNAS]
    conexao = PostgresHook(postgres_conn_id="ans_dw").get_conn()
    total = 0
    competencias = set()
    try:
        with conexao, conexao.cursor() as cursor, open(
            arquivo["caminho"], encoding="utf-8-sig", newline=""
        ) as f:
            leitor = csv.reader(f, delimiter=";")
            conferir_cabecalho(next(leitor))
            cursor.execute("CREATE SCHEMA IF NOT EXISTS bronze")
            cursor.execute(
                "CREATE TABLE IF NOT EXISTS bronze.beneficiarios ("
                + ", ".join(f"{c} text" for c in colunas_sql)
                + ", _publicado_em timestamptz NOT NULL, "
                "_carregado_em timestamptz NOT NULL DEFAULT now())"
            )
            cursor.execute("TRUNCATE bronze.beneficiarios")
            with cursor.copy(
                f"COPY bronze.beneficiarios ({', '.join(colunas_sql)}, "
                f"_publicado_em) FROM STDIN"
            ) as copia:
                for linha in leitor:
                    if not any(campo.strip() for campo in linha):
                        continue
                    if len(linha) != len(COLUNAS):
                        raise ValueError(
                            f"Linha {leitor.line_num} com {len(linha)} colunas; "
                            f"esperadas {len(COLUNAS)}."
                        )
                    competencias.add(linha[7])
                    copia.write_row(linha + [arquivo["publicado_em"]])
                    total += 1
            if total == 0:
                raise ValueError(f"{arquivo['caminho']} veio sem linhas.")
            # O arquivo é de uma competência só; mais de uma indica arquivo
            # montado de forma diferente do esperado.
            if len(competencias) != 1:
                raise ValueError(f"Competências no arquivo: {sorted(competencias)}")
    finally:
        conexao.close()
    return total

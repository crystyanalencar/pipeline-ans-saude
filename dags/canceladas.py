"""Download e carga do cadastro de operadoras canceladas na bronze.

O Relatorio_cadop_canceladas.csv traz toda operadora que já saiu do registro
da ANS, com o layout do cadastro de ativas mais a data e o motivo do
descredenciamento. É uma lista acumulada, sem fotos por dia: cada publicação
contém as anteriores, então a bronze guarda só a mais recente e cada carga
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
    "operadoras_de_plano_de_saude_canceladas/Relatorio_cadop_canceladas.csv"
)
PASTA = Path("/opt/airflow/data/cadop_canceladas")

# Cabeçalho esperado, na ordem do arquivo. Layout novo faz a carga falhar em
# vez de gravar colunas trocadas.
COLUNAS = [
    "REGISTRO_OPERADORA", "CNPJ", "RAZAO_SOCIAL", "NOME_FANTASIA",
    "MODALIDADE", "LOGRADOURO", "NUMERO", "COMPLEMENTO", "BAIRRO", "CIDADE",
    "UF", "CEP", "DDD", "TELEFONE", "FAX", "ENDERECO_ELETRONICO",
    "REPRESENTANTE", "CARGO_REPRESENTANTE", "REGIAO_DE_COMERCIALIZACAO",
    "DATA_REGISTRO_ANS", "DATA_DESCREDENCIAMENTO",
    "MOTIVO_DO_DESCREDENCIAMENTO",
]


def conferir_cabecalho(cabecalho: list[str]) -> None:
    if cabecalho != COLUNAS:
        raise ValueError(f"Layout das canceladas mudou: {cabecalho}")


def publicado_em() -> datetime:
    """Data de publicação (Last-Modified) do arquivo na ANS."""
    resposta = requests.head(URL, timeout=60, allow_redirects=True)
    resposta.raise_for_status()
    return parsedate_to_datetime(resposta.headers["Last-Modified"])


def publicacao_gravada() -> datetime | None:
    """Data de publicação do arquivo que está na bronze, ou None se a tabela
    ainda não existe ou está vazia."""
    hook = PostgresHook(postgres_conn_id="ans_dw")
    existe = hook.get_first("SELECT to_regclass('bronze.cadop_canceladas')")[0]
    if existe is None:
        return None
    return hook.get_first(
        "SELECT max(_publicado_em) FROM bronze.cadop_canceladas"
    )[0]


def precisa_carregar(gravado: datetime | None, publicado: datetime) -> bool:
    """Carrega na primeira vez e sempre que a ANS publicar arquivo mais novo
    que o gravado."""
    return gravado is None or publicado > gravado


def baixar() -> dict:
    """Baixa o CSV para data/cadop_canceladas/ e devolve caminho e publicação."""
    PASTA.mkdir(parents=True, exist_ok=True)
    destino = PASTA / "Relatorio_cadop_canceladas.csv"
    descritor, nome = tempfile.mkstemp(dir=PASTA, suffix=".tmp")
    temporario = Path(nome)
    try:
        with requests.get(URL, timeout=120, stream=True) as resposta:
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
    """Substitui bronze.cadop_canceladas pelo conteúdo do arquivo.

    TRUNCATE e COPY na mesma transação: quem consulta durante a carga vê a
    lista anterior inteira até o COMMIT, e uma falha no meio mantém a
    anterior.
    """
    colunas_sql = [c.lower() for c in COLUNAS]
    conexao = PostgresHook(postgres_conn_id="ans_dw").get_conn()
    total = 0
    try:
        with conexao, conexao.cursor() as cursor, open(
            arquivo["caminho"], encoding="utf-8-sig", newline=""
        ) as f:
            leitor = csv.reader(f, delimiter=";")
            conferir_cabecalho(next(leitor))
            cursor.execute("TRUNCATE bronze.cadop_canceladas")
            with cursor.copy(
                f"COPY bronze.cadop_canceladas ({', '.join(colunas_sql)}, "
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
                    copia.write_row(linha + [arquivo["publicado_em"]])
                    total += 1
            if total == 0:
                raise ValueError(f"{arquivo['caminho']} veio sem linhas.")
    finally:
        conexao.close()
    return total

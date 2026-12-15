"""Download e carga das demonstrações contábeis da ANS na bronze.

Usado pela ingestão trimestral (ingestao_contabil) e pela revisão de
republicações (revisao_contabil). A ANS publica um zip por trimestre, com um
CSV cujo layout mudou ao longo dos anos:

- 2017 a 2021: latin-1, data DD/MM/AAAA, sem VL_SALDO_INICIAL (3T2017 traz
  DT_CARGA a mais);
- 2022: utf-8, data AAAA/MM/DD, com VL_SALDO_INICIAL;
- 2023 em diante: utf-8, data AAAA-MM-DD.

A bronze guarda tudo como texto, como veio; a normalização fica no dbt.
"""

from __future__ import annotations

import csv
import io
import os
import tempfile
import zipfile
from datetime import date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook

BASE_URL = "https://dadosabertos.ans.gov.br/FTP/PDA/demonstracoes_contabeis"
PASTA = Path("/opt/airflow/data/contabil")
FUSO = ZoneInfo("America/Sao_Paulo")

# Arquivos fora do padrão <N>T<ano>.zip.
NOMES_EXCECAO = {date(2017, 7, 1): "3-Trimestre.zip"}

OBRIGATORIAS = ["DATA", "REG_ANS", "CD_CONTA_CONTABIL", "DESCRICAO", "VL_SALDO_FINAL"]
# VL_SALDO_INICIAL só existe de 2022 em diante (nulo antes); DT_CARGA só no
# 3T2017 e é ignorada. Qualquer outra coluna é layout novo: a carga falha.
OPCIONAIS = ["VL_SALDO_INICIAL", "DT_CARGA"]

COLUNAS_BRONZE = [
    "data", "reg_ans", "cd_conta_contabil", "descricao",
    "vl_saldo_inicial", "vl_saldo_final", "_trimestre", "_publicado_em",
]


def inicio_do_trimestre(dia: date) -> date:
    return date(dia.year, 3 * ((dia.month - 1) // 3) + 1, 1)


def trimestre_da_run(run_after: datetime) -> date:
    """Primeiro dia do último trimestre fechado antes do run_after (Brasília).

    A run agendada para 01/04/2017 carrega o 1T2017; uma run manual no meio
    de um trimestre carrega o anterior, que é o último que pode estar
    publicado.
    """
    dia = run_after.astimezone(FUSO).date()
    return inicio_do_trimestre(inicio_do_trimestre(dia) - timedelta(days=1))


def rotulo(trimestre: date) -> str:
    """3T2026, como a ANS nomeia o arquivo."""
    return f"{(trimestre.month - 1) // 3 + 1}T{trimestre.year}"


def url_do_trimestre(trimestre: date) -> str:
    nome = NOMES_EXCECAO.get(trimestre, f"{rotulo(trimestre)}.zip")
    return f"{BASE_URL}/{trimestre.year}/{nome}"


def conferir_cabecalho(cabecalho: list[str]) -> None:
    faltando = [c for c in OBRIGATORIAS if c not in cabecalho]
    desconhecidas = [c for c in cabecalho if c not in OBRIGATORIAS + OPCIONAIS]
    if faltando or desconhecidas or len(set(cabecalho)) != len(cabecalho):
        raise ValueError(
            f"Layout da contabilidade mudou: faltando {faltando}, "
            f"desconhecidas {desconhecidas}, cabeçalho {cabecalho}"
        )


def decodificar(dados: bytes) -> str:
    """utf-8 (2022 em diante) ou latin-1 (até 2021). latin-1 aceita qualquer
    byte, então só é tentado depois do utf-8 falhar."""
    try:
        return dados.decode("utf-8-sig")
    except UnicodeDecodeError:
        return dados.decode("latin-1")


def publicado_em(url: str) -> datetime | None:
    """Data de publicação (Last-Modified) do arquivo, ou None se ainda não
    existe. Outro erro HTTP levanta, para o retry tratar."""
    resposta = requests.head(url, timeout=60, allow_redirects=True)
    if resposta.status_code == 404:
        return None
    resposta.raise_for_status()
    return parsedate_to_datetime(resposta.headers["Last-Modified"])


def baixar_trimestre(trimestre: date) -> dict:
    """Baixa o zip do trimestre para data/contabil/<N>T<ano>.zip."""
    url = url_do_trimestre(trimestre)
    PASTA.mkdir(parents=True, exist_ok=True)
    destino = PASTA / f"{rotulo(trimestre)}.zip"
    # Nome único por execução: a ingestão e a revisão podem baixar o mesmo
    # trimestre ao mesmo tempo.
    descritor, nome = tempfile.mkstemp(
        dir=PASTA, prefix=f"{destino.stem}.", suffix=".tmp"
    )
    temporario = Path(nome)

    try:
        with requests.get(url, timeout=300, stream=True) as resposta:
            resposta.raise_for_status()
            publicado = parsedate_to_datetime(resposta.headers["Last-Modified"])
            with os.fdopen(descritor, "wb") as f:
                for bloco in resposta.iter_content(chunk_size=1 << 20):
                    f.write(bloco)

        # Uma resposta que não é zip (página de erro, download truncado) não
        # pode substituir o arquivo bom já guardado.
        if not zipfile.is_zipfile(temporario):
            raise ValueError(f"{url} não devolveu um zip válido.")
        temporario.replace(destino)
    finally:
        temporario.unlink(missing_ok=True)
    return {
        "caminho": str(destino),
        "trimestre": trimestre.isoformat(),
        "publicado_em": publicado.isoformat(),
    }


def linhas_do_zip(caminho: str):
    """Gera o cabeçalho e depois as linhas do único CSV dentro do zip."""
    with zipfile.ZipFile(caminho) as zf:
        csvs = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(csvs) != 1:
            raise ValueError(f"Esperado um CSV em {caminho}, achados {csvs}.")
        texto = decodificar(zf.read(csvs[0]))
    yield from csv.reader(io.StringIO(texto, newline=""), delimiter=";")


def carregar_trimestre(arquivo: dict) -> int:
    """Grava o trimestre em bronze.contabil, substituindo o que já houver dele.

    DELETE e COPY na mesma transação: recarregar o trimestre (retry, backfill
    de novo, republicação) não duplica, e uma falha no meio não deixa o
    trimestre pela metade.
    """
    linhas = linhas_do_zip(arquivo["caminho"])
    cabecalho = [c.strip() for c in next(linhas)]
    conferir_cabecalho(cabecalho)
    posicao = {c: i for i, c in enumerate(cabecalho)}
    largura = len(cabecalho)
    inicial = posicao.get("VL_SALDO_INICIAL")

    conexao = PostgresHook(postgres_conn_id="ans_dw").get_conn()
    total = 0
    try:
        with conexao, conexao.cursor() as cursor:
            cursor.execute("CREATE SCHEMA IF NOT EXISTS bronze")
            cursor.execute(
                "CREATE TABLE IF NOT EXISTS bronze.contabil ("
                "data text, reg_ans text, cd_conta_contabil text, descricao text, "
                "vl_saldo_inicial text, vl_saldo_final text, "
                "_trimestre date NOT NULL, _publicado_em timestamptz NOT NULL, "
                "_carregado_em timestamptz NOT NULL DEFAULT now())"
            )
            cursor.execute(
                "CREATE INDEX IF NOT EXISTS contabil_trimestre "
                "ON bronze.contabil (_trimestre)"
            )
            # Duas cargas do mesmo trimestre (ingestão e revisão) se
            # serializam aqui; sem a trava, o DELETE de uma não veria as
            # linhas ainda não confirmadas da outra, e o trimestre duplicaria.
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext('bronze.contabil'), %s)",
                (date.fromisoformat(arquivo["trimestre"]).toordinal(),),
            )
            cursor.execute(
                "DELETE FROM bronze.contabil WHERE _trimestre = %s",
                (arquivo["trimestre"],),
            )
            with cursor.copy(
                f"COPY bronze.contabil ({', '.join(COLUNAS_BRONZE)}) FROM STDIN"
            ) as copia:
                for numero, linha in enumerate(linhas, start=2):
                    if linha_vazia(linha):
                        continue  # em branco ou só separadores
                    if len(linha) != largura:
                        raise ValueError(
                            f"Linha {numero} com {len(linha)} colunas; "
                            f"esperadas {largura}."
                        )
                    copia.write_row([
                        linha[posicao["DATA"]],
                        linha[posicao["REG_ANS"]],
                        linha[posicao["CD_CONTA_CONTABIL"]],
                        linha[posicao["DESCRICAO"]],
                        linha[inicial] if inicial is not None else None,
                        linha[posicao["VL_SALDO_FINAL"]],
                        arquivo["trimestre"],
                        arquivo["publicado_em"],
                    ])
                    total += 1
            if total == 0:
                raise ValueError(f"{arquivo['caminho']} veio sem linhas.")
            # Controle de cargas: uma linha por trimestre, na mesma transação.
            # A revisão e o incremental do dbt consultam esta tabela em vez de
            # varrer a bronze inteira.
            cursor.execute(
                "CREATE TABLE IF NOT EXISTS bronze.contabil_cargas ("
                "_trimestre date PRIMARY KEY, _publicado_em timestamptz NOT NULL, "
                "_carregado_em timestamptz NOT NULL DEFAULT now(), "
                "linhas integer NOT NULL, arquivo text NOT NULL)"
            )
            cursor.execute(
                "INSERT INTO bronze.contabil_cargas "
                "(_trimestre, _publicado_em, linhas, arquivo) "
                "VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (_trimestre) DO UPDATE SET "
                "_publicado_em = EXCLUDED._publicado_em, "
                "_carregado_em = now(), linhas = EXCLUDED.linhas, "
                "arquivo = EXCLUDED.arquivo",
                (arquivo["trimestre"], arquivo["publicado_em"], total,
                 Path(arquivo["caminho"]).name),
            )
    finally:
        conexao.close()
    return total


def comparar(gravado: dict[str, datetime], publicado: dict[str, datetime]) -> list[str]:
    """Trimestres já na bronze cujo arquivo foi republicado (Last-Modified
    mais novo que o gravado), em ordem. Trimestre que ainda não está na bronze
    é da ingestão, não da revisão."""
    return sorted(
        t for t, data in publicado.items() if t in gravado and data > gravado[t]
    )


def publicacoes_gravadas() -> dict[str, datetime]:
    """Data de publicação gravada de cada trimestre (controle de cargas)."""
    hook = PostgresHook(postgres_conn_id="ans_dw")
    linhas = hook.get_records(
        "SELECT _trimestre, _publicado_em FROM bronze.contabil_cargas"
    )
    return {t.isoformat(): data for t, data in linhas}


def linha_vazia(linha: list[str]) -> bool:
    """Linha em branco ou só com separadores (o 2T2018 traz 155 mil ';;;;')."""
    return not any(campo.strip() for campo in linha)

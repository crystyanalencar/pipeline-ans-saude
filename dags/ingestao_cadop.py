"""Ingestão diária do cadastro de operadoras da ANS na camada bronze.

O Relatorio_cadop.csv é uma foto do dia: a ANS reescreve o arquivo toda
madrugada e ele não tem coluna de última atualização. Por isso cada execução
guarda a foto inteira com a data de carga, e o histórico (CDC) sai da
comparação entre fotos no dbt snapshot.

As operadoras canceladas vêm de outro arquivo, uma lista acumulada com a data
e o motivo do descredenciamento, carregada num ramo independente: uma falha
nele não impede a foto das ativas, que não pode ser refeita em outro dia.
"""

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

import canceladas
from assets import BRONZE_CADOP, BRONZE_CADOP_CANCELADAS

URL_CADOP = (
    "https://dadosabertos.ans.gov.br/FTP/PDA/"
    "operadoras_de_plano_de_saude_ativas/Relatorio_cadop.csv"
)
PASTA_CADOP = Path("/opt/airflow/data/cadop")
FUSO = ZoneInfo("America/Sao_Paulo")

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


def data_de_carga() -> date:
    """Dia da foto, no fuso de Brasília.

    Vem do run_after, que existe em toda execução (agendada ou manual). O
    relógio do container está em UTC, e depois das 21h ele já estaria no dia
    seguinte.
    """
    contexto = get_current_context()
    dia = contexto["dag_run"].run_after.astimezone(FUSO).date()
    hoje = datetime.now(FUSO).date()
    # O arquivo é sempre a foto de hoje: reexecutar uma run antiga gravaria a
    # foto de hoje com a data errada.
    if dia != hoje:
        raise ValueError(
            f"Execução de {dia} não pode ser refeita em {hoje}: "
            "a fonte só publica a foto do dia."
        )
    return dia


@dag(
    dag_id="ingestao_cadop",
    # A ANS reescreve o arquivo por volta das 06:30 (Last-Modified).
    schedule=CronTriggerTimetable("0 8 * * *", timezone="America/Sao_Paulo"),
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["ans", "bronze", "cadop"],
)
def ingestao_cadop():

    @task
    def baixar() -> dict:
        """Baixa o CSV para data/cadop/<data>.csv e devolve caminho e data."""
        dia = data_de_carga()
        PASTA_CADOP.mkdir(parents=True, exist_ok=True)
        destino = PASTA_CADOP / f"{dia.isoformat()}.csv"

        resposta = requests.get(URL_CADOP, timeout=60)
        resposta.raise_for_status()

        # A ANS reescreve o arquivo por volta das 06:30. Antes disso, ou num
        # dia em que ela não publicar, o arquivo ainda é o de ontem: falhar
        # deixa o retry tentar de novo, em vez de gravar a foto de ontem como
        # se fosse a de hoje.
        publicado = (
            parsedate_to_datetime(resposta.headers["Last-Modified"])
            .astimezone(FUSO)
            .date()
        )
        if publicado != dia:
            raise ValueError(
                f"Arquivo publicado em {publicado}: ainda não é a foto de {dia}."
            )

        # Confere o cabeçalho antes de gravar: uma resposta inesperada não
        # pode sobrescrever o CSV bom já guardado para o dia.
        primeira_linha = (resposta.content.decode("utf-8").splitlines() or [""])[0]
        conferir_cabecalho(next(csv.reader([primeira_linha], delimiter=";")))

        # Grava num temporário e renomeia: uma falha no meio não deixa um CSV
        # truncado com o nome definitivo.
        temporario = destino.with_suffix(".tmp")
        temporario.write_bytes(resposta.content)
        temporario.replace(destino)
        return {"caminho": str(destino), "data_carga": dia.isoformat()}

    # Ao terminar com sucesso, marca a bronze do cadastro como atualizada; é o
    # que dispara a transformacao_dbt.
    @task(outlets=[BRONZE_CADOP])
    def carregar_bronze(arquivo: dict) -> int:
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

    carregar_bronze(baixar())

    @task.short_circuit
    def canceladas_mudou() -> bool:
        return canceladas.precisa_carregar(
            canceladas.publicacao_gravada(), canceladas.publicado_em()
        )

    @task
    def baixar_canceladas() -> dict:
        return canceladas.baixar()

    # Marca a bronze das canceladas como atualizada; dispara a
    # transformacao_dbt.
    @task(outlets=[BRONZE_CADOP_CANCELADAS])
    def carregar_canceladas(arquivo: dict) -> int:
        return canceladas.carregar(arquivo)

    arquivo_canceladas = baixar_canceladas()
    canceladas_mudou() >> arquivo_canceladas
    carregar_canceladas(arquivo_canceladas)


ingestao_cadop()
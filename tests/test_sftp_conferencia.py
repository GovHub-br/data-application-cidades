"""A conferência do SFTP (sftp_conferencia_dag): a situação de cada arquivo e o relatório."""

from datetime import datetime, timezone

import pytest

from dags.snh.data_ingest.sftp import sftp_conferencia_dag as conf
from dags.snh.data_ingest.sftp import sftp_ingest_dag as ingest
from plugins.datalake import contract

PASTA = "/home/fabrica/GEFUS"
RAW = "snh/raw/sftp/fabrica/GEFUS/load_id=20261208T000000Z"
COM = "202610_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv"  # tem contrato
SEM = "BB_AF_DIEMP_ANDAMENTO_OBRA_20261201.txt"  # não tem
MTIME = 1_780_000_000


def linha(nome, status="success", chave=None, mtime=MTIME, erro=None, hora=1):
    return {
        "sftp_path": f"{PASTA}/{nome}",
        "file_mtime": datetime.fromtimestamp(mtime, timezone.utc),
        "status": status,
        "minio_key": chave,
        "error_message": erro,
        "finished_at": datetime(2026, 12, 8, hora, tzinfo=timezone.utc),
    }


def conv(chave, status, hora=1, erro=None, saida=None):
    return {
        "raw_key": chave,
        "staging_key": saida,
        "status": status,
        "error_message": erro,
        "created_at": datetime(2026, 12, 8, hora, tzinfo=timezone.utc),
    }


def situacao(nome, ingestao=(), conversao=(), raw=()):
    [x] = conf.conferir([(f"{PASTA}/{nome}", 1, MTIME)], ingestao, conversao, raw, contract.load())
    return x["situacao"]


K, S = f"{RAW}/{COM}", f"{RAW}/{SEM}"
Z = f"{RAW}/base.zip"


@pytest.mark.parametrize(
    "esperado, nome, ingestao, conversao, raw",
    [
        (conf.NUNCA_BAIXADO, COM, [], [], []),
        (conf.CANAL_MANUAL, COM, [], [], [f"snh/raw/sftp/fabrica/GEFUS/{COM}"]),
        (conf.VERSAO_NOVA, COM, [linha(COM, chave=K, mtime=1)], [conv(K, "converted")], [K]),
        (conf.ERRO_BAIXAR, COM, [linha(COM, "error")], [], []),
        (conf.RECUSADO, COM, [linha(COM, "rejected")], [], []),
        (conf.DUPLICADO, COM, [linha(COM, "duplicate")], [], []),
        (conf.SEM_SUPORTE, "a.7z", [], [], []),
        (conf.NA_STAGING, COM, [linha(COM, chave=K)], [conv(K, "converted")], [K]),
        (conf.NA_STAGING, COM, [linha(COM, chave=K)], [conv(K, "skipped_already")], [K]),
        (conf.QUARENTENA, COM, [linha(COM, chave=K)], [conv(K, "quarantined")], [K]),
        (conf.FORA_DA_RAW, COM, [linha(COM, chave=K)], [conv(K, "converted")], []),
        # sem contrato o arquivo fica só na raw
        (conf.SEM_CONTRATO, SEM, [linha(SEM, chave=S)], [], [S]),
        (conf.SEM_CONTRATO, SEM, [linha(SEM, chave=S)], [conv(S, "uncataloged")], [S]),
        (conf.NA_STAGING, SEM, [linha(SEM, chave=S)], [conv(S, "converted")], [S]),
        # o contrato entrou depois do arquivo, ou a conversão nem chegou a rodar
        (conf.FALTA_CONVERTER, COM, [linha(COM, chave=K)], [conv(K, "uncataloged")], [K]),
        (conf.FALTA_CONVERTER, COM, [linha(COM, chave=K)], [], [K]),
        # um erro antigo que já foi refeito não conta
        (
            conf.NA_STAGING,
            COM,
            [linha(COM, "error", hora=1), linha(COM, chave=K, hora=2)],
            [conv(K, "error", hora=1), conv(K, "converted", hora=2, saida="snh/staging/x.parquet")],
            [K],
        ),
        # e o inverso: a última tentativa falhou, mesmo com um parquet da anterior
        (
            conf.ERRO_CONVERTER,
            COM,
            [linha(COM, chave=K)],
            [conv(K, "converted", hora=1, saida="snh/staging/x.parquet"), conv(K, "error", hora=2)],
            [K],
        ),
        # as abas de uma mesma tentativa contam juntas
        (
            conf.ERRO_CONVERTER,
            COM,
            [linha(COM, chave=K)],
            [conv(K, "converted", saida="a"), conv(K, "error", saida="b")],
            [K],
        ),
        # o controle antigo não tem load_id, e a chave dele pode não existir mais na raw
        (
            conf.CONTROLE_ANTIGO,
            "base.zip",
            [linha("base.zip@a.txt", chave="snh/raw/sftp/fabrica/GEFUS/a.txt")],
            [],
            [],
        ),
        # zip: um membro com erro basta, mesmo com os outros na staging
        (
            conf.ERRO_CONVERTER,
            "base.zip",
            [linha("base.zip", chave=f"{Z}/a.txt")],
            [conv(f"{Z}/a.txt", "converted"), conv(f"{Z}/b.txt", "error")],
            [f"{Z}/a.txt", f"{Z}/b.txt"],
        ),
    ],
)
def test_situacao_de_cada_arquivo(esperado, nome, ingestao, conversao, raw):
    assert situacao(nome, ingestao, conversao, raw) == esperado


def test_relatorio_compara_a_serie_e_lista_o_que_reprocessar():
    base = "_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv"
    linhas = [
        {"situacao": s, "arquivo": f"{PASTA}/{n}{base}", "data": d, "detalhe": ""}
        for s, n, d in [
            (conf.NA_STAGING, "202609", "2026-10-18"),
            (conf.FORA_DA_RAW, "202610", "2026-11-18"),
            (conf.FALTA_CONVERTER, "202611", "2026-12-01"),
            (conf.ERRO_CONVERTER, "202612", "2026-12-05"),
            (conf.NUNCA_BAIXADO, "202701", "2026-12-12"),
        ]
    ]
    texto = conf.relatorio(linhas, ["sftp_geavo /x: sem acesso"])
    assert f"{PASTA}/#{base} | 1/5 | 2026-10-18/2026-12-12" in texto
    assert "NÃO LISTADO" in texto
    # só o que precisa baixar de novo, um caminho por linha; a conversão é da sftp_ingest_dag
    linhas_texto = texto.splitlines()
    i = linhas_texto.index("um por linha")
    assert linhas_texto[i + 1 : i + 2] == [f"{PASTA}/202610{base}"]
    assert (
        f"{PASTA}/202611{base}" not in linhas_texto and f"{PASTA}/202612{base}" not in linhas_texto
    )
    assert any("sftp_ingest_dag" in x for x in linhas_texto[i + 2 :])


def test_so_o_fora_da_raw_vai_para_o_files():
    assert conf.REPROCESSAR == (conf.FORA_DA_RAW,)


def test_mesmos_logins_e_retry_da_sftp_ingest_dag():
    assert conf.LOGINS == ingest.LOGINS
    assert conf.LAKE_CONN == ingest.LAKE_CONN
    # só o modo: o boto reescreve max_attempts na Config quando um cliente é criado com ela
    assert conf.LAKE_CLIENT.retries["mode"] == ingest.LAKE_CLIENT.retries["mode"] == "legacy"

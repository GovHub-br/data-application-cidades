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


def linha(nome, status="success", chave=None, mtime=MTIME, erro=None, hora=1, hash=None):
    return {
        "sftp_path": f"{PASTA}/{nome}",
        "file_mtime": datetime.fromtimestamp(mtime, timezone.utc),
        "status": status,
        "minio_key": chave,
        "error_message": erro,
        "finished_at": datetime(2026, 12, 8, hora, tzinfo=timezone.utc) if hora else None,
        "file_hash": hash,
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


def test_arquivo_superado_nao_e_falta_converter():
    superado = [conv(K, "skipped_superseded", erro="superado por x")]
    assert situacao(COM, [linha(COM, chave=K)], superado, [K]) == conf.SUPERADO


def mask(chave, hash):
    return {"minio_key": chave, "masked_hash": hash}


def stag(raw, saida):
    return {"raw_key": raw, "staging_key": saida, "status": "converted"}


R1 = "snh/raw/sftp/fabrica/GEFUS/load_id=20261201T000000Z/a.zip/x.csv"
R2 = "snh/raw/sftp/fabrica/GEFUS/load_id=20261202T000000Z/b.zip/x.csv"
S1, S2 = (
    "snh/staging/sftp/fabrica/GEFUS/a.zip/x.parquet",
    "snh/staging/sftp/fabrica/GEFUS/b.zip/x.parquet",
)
ANTIGA = "snh/raw/sftp/fabrica/GEFUS/x.csv"  # sem load_id


def apurar(masking, raw, conversao=(), existentes=None):
    tamanhos = existentes if existentes is not None else {S1: 7, S2: 9}
    return conf.duplicatas(masking, raw, list(conversao), tamanhos.get)


def test_duplicatas_mesmo_membro_em_dois_zips_mantem_o_que_tem_staging_e_apaga_a_copia():
    info = apurar(
        [mask(R1, "h"), mask(R2, "h"), mask(R1 + "2", "outro")],
        {R1: 100, R2: 120},
        [stag(R2, S2)],  # a que vence no dbt (carga mais nova) é a que tem staging
    )
    assert info["grupos"] == [{"hash": "h", "manter": (R2, 120), "apagar": [("raw", R1, 100)]}]
    info = apurar([mask(R1, "h"), mask(R2, "h")], {R1: 100, R2: 120}, [stag(R1, S1), stag(R2, S2)])
    assert info["grupos"][0]["apagar"] == [("raw", R1, 100), ("staging", S1, 7)]
    texto = conf.relatorio([], [], info)
    assert "1 conteúdo(s)" in texto and f"MANTER {R2} (120 bytes)" in texto
    assert f"APAGAR raw {R1} (100 bytes)" in texto and f"APAGAR staging {S1} (7 bytes)" in texto
    assert "total a apagar: 107 bytes" in texto
    assert "Duplicatas na raw: 0 conteúdo(s)" in conf.relatorio([], [])


def test_o_mesmo_arquivo_em_duas_cargas_mantem_a_mais_nova_que_o_dbt_le():
    base = "snh/raw/sftp/fabrica/GEFUS/load_id={}/INT058_MinisterioCidades_PNHR_BB_PF_20261001.TXT"
    antiga, nova = base.format("20261101T000000Z"), base.format("20261201T000000Z")
    info = apurar([mask(antiga, "h"), mask(nova, "h")], {antiga: 1, nova: 1}, [stag(nova, S2)])
    assert info["grupos"][0]["manter"][0] == nova
    assert [x[1] for x in info["grupos"][0]["apagar"]] == [antiga]


def test_conteudo_igual_com_outro_nome_nao_e_duplicata():
    outro = R2.replace("x.csv", "y.csv")
    assert apurar([mask(R1, "h"), mask(outro, "h")], {R1: 1, outro: 1})["grupos"] == []


def test_duplicatas_ignora_chave_fora_da_raw_e_staging_inexistente():
    info = apurar([mask(R1, "h"), mask(R2, "h")], {R1: 1, R2: 2}, [stag(R1, S1)], existentes={})
    assert info["grupos"][0]["apagar"] == [("raw", R1, 1)]  # sem o objeto da staging
    assert apurar([mask(R1, "h"), mask(R2, "h")], {R1: 1})["grupos"] == []  # a cópia já saiu


def test_chave_antiga_sem_load_id_fica_fora_do_apagar():
    info = apurar([mask(ANTIGA, "h"), mask(R1, "h"), mask(R2, "h")], {ANTIGA: 5, R1: 1, R2: 2})
    assert info["grupos"] == [] and info["antigas"] == 2
    texto = conf.relatorio([], [], info)
    assert "2 chaves novas com o mesmo conteúdo de uma chave antiga (sem load_id)" in texto
    assert "não indicadas para apagar" in texto


def test_csv_da_limpeza_tem_as_colunas_e_uma_linha_por_objeto():
    info = apurar([mask(R1, "h"), mask(R2, "h")], {R1: 100, R2: 120}, [stag(R1, S1)])
    linhas = conf.csv_duplicatas(info).splitlines()
    assert linhas == [
        "hash,acao,camada,chave,bytes",
        f"h,manter,raw,{R2},120",
        f"h,apagar,raw,{R1},100",
        f"h,apagar,staging,{S1},7",
    ]
    assert conf.csv_duplicatas({"grupos": [], "antigas": 0}) == "hash,acao,camada,chave,bytes\n"


def test_copia_apagada_nao_vira_fora_da_raw_mas_o_que_perdeu_o_conteudo_vira():
    chave = f"{RAW}/{COM}"
    outra = f"snh/raw/sftp/fabrica/GEFUS/load_id=20261201T000000Z/z.zip/{COM}"  # o mesmo arquivo
    ingestao = [linha(COM, chave=chave)]
    sem_a_copia = conf.conferir(
        [(f"{PASTA}/{COM}", 1, MTIME)],
        ingestao,
        [],
        [outra],
        contract.load(),
        [mask(chave, "h"), mask(outra, "h")],
    )
    assert sem_a_copia[0]["situacao"] == conf.DUPLICATA_REMOVIDA
    assert conf.DUPLICATA_REMOVIDA not in conf.REPROCESSAR
    perdeu = conf.conferir(
        [(f"{PASTA}/{COM}", 1, MTIME)], ingestao, [], [], contract.load(), [mask(chave, "h")]
    )
    assert perdeu[0]["situacao"] == conf.FORA_DA_RAW


def moved(origem, nova=COM):
    return linha(nova, "moved", erro=f"mesmo arquivo de {PASTA}/{origem}")


def test_movido_vale_o_que_foi_feito_do_arquivo_de_origem():
    k = f"{RAW}/{COM}"
    origem = linha("ANTERIORES/" + COM, chave=k)
    na_raw = situacao(COM, [moved("ANTERIORES/" + COM), origem], [conv(k, "converted")], [k])
    assert na_raw == conf.JA_INGERIDO
    assert situacao(COM, [moved("ANTERIORES/" + COM), origem], [], []) == conf.FORA_DA_RAW


def test_movido_nao_conta_na_serie_como_fora_da_staging():
    linhas = [
        {
            "situacao": conf.NA_STAGING,
            "arquivo": f"{PASTA}/202610_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv",
            "data": "2026-10-01",
            "detalhe": "",
        },
        {
            "situacao": conf.JA_INGERIDO,
            "arquivo": f"{PASTA}/202611_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv",
            "data": "2026-11-01",
            "detalhe": "",
        },
    ]
    assert (
        f"{PASTA}/#_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv | 1/1 | 2026-10-01/2026-10-01"
        in conf.relatorio(linhas, [])
    )


def test_so_o_fora_da_raw_vai_para_o_files():
    assert conf.REPROCESSAR == (conf.FORA_DA_RAW,)


def test_mesmos_logins_e_retry_da_sftp_ingest_dag():
    assert conf.LOGINS == ingest.LOGINS
    assert conf.LAKE_CONN == ingest.LAKE_CONN
    # só o modo: o boto reescreve max_attempts na Config quando um cliente é criado com ela
    assert conf.LAKE_CLIENT.retries["mode"] == ingest.LAKE_CLIENT.retries["mode"] == "legacy"

"""raw_para_staging dividido em scripts/conversao/: a ligação entre os módulos.

Cobre o que a divisão pode quebrar sem nenhum teste de formato perceber: configuração
copiada no import de cada módulo, caminhos relativos ao pacote, log, a CLI e o `run()`
que a DAG chama, de ponta a ponta.
"""

import hashlib
import inspect
import io
import json
import logging
import os
import subprocess
import sys
from pathlib import Path

import openpyxl
import pandas as pd
import pyarrow.parquet as pq
import pytest

from tests.conftest import TEST_ENV, fresh_import

RAIZ = Path(__file__).parents[1]
SCRIPTS = RAIZ / "scripts"


@pytest.fixture
def carregar(monkeypatch, tmp_path):
    """Importa o entrypoint do zero, com o ambiente do teste."""

    def _carregar(**extra):
        return fresh_import(
            monkeypatch,
            "raw_para_staging",
            "conversao",
            LAKE_TMPDIR=str(tmp_path),
            **extra,
        )

    return _carregar


def _modulo(nome):
    return sys.modules[f"conversao.{nome}"]


# Configuração


def test_ambiente_chega_a_todos_os_modulos(carregar, tmp_path):
    carregar(MASKING_PREFIX="bruto/", STAGING_PREFIX="stg/")
    # cada módulo copia a constante no import: um que lesse antes do ambiente divergiria
    assert _modulo("processamento").TMPDIR == str(tmp_path)
    assert _modulo("pendente").TMPDIR == str(tmp_path)
    assert _modulo("processamento")._staging_key("bruto/a/b.csv") == "stg/a/b.parquet"
    assert _modulo("processamento")._dryrun_key("stg/a/b.parquet") == (
        "snh/staging_dryrun/a/b.parquet"
    )
    # o prefixo do raw também decide a identidade dos gêmeos
    assert _modulo("gemeos")._stem_sem_extensao("bruto/abecip/2025-10/x.csv") == (
        "abecip/2025-10/x"
    )


def test_artefatos_locais_continuam_ao_lado_do_script(carregar):
    carregar()
    config = _modulo("config")
    assert config.SCRIPTS_DIR == SCRIPTS.resolve()
    assert config._LOG_FILE.parent == SCRIPTS.resolve()
    assert config._LOG_FILE.name.startswith("raw_para_staging_")


def test_sem_artefatos_nao_instala_handler(carregar):
    antes = list(logging.root.handlers)
    carregar()
    assert logging.root.handlers == antes


def test_log_dos_modulos_chega_ao_root(carregar, caplog):
    carregar()
    with caplog.at_level(logging.INFO):
        logging.getLogger("conversao.processamento").info("sinal")
    assert "sinal" in caplog.text


def test_auditoria_vai_ao_minio_e_a_copia_local_ao_lado_do_script(carregar, tmp_path, monkeypatch):
    carregar()
    controle = _modulo("controle")
    monkeypatch.setattr(controle, "_LOCAL_ARTIFACTS", True)
    monkeypatch.setattr(controle, "SCRIPTS_DIR", tmp_path)
    enviados = {}

    class Minio:
        def put_object(self, key, dados):
            enviados[key] = dados

    controle._gravar_auditoria(
        Minio(), "abc", [{"raw_key": "snh/raw/a.csv", "column_map": {"A": "a"}}]
    )

    chave = "snh/audit/staging/execution_id=abc/part-0.parquet"
    assert list(enviados) == [chave]
    df = pd.read_parquet(io.BytesIO(enviados[chave]))
    assert json.loads(df.loc[0, "column_map"]) == {"A": "a"}
    assert (tmp_path / "auditoria_staging_abc.parquet").exists()


# Entrypoint


def test_run_mantem_a_assinatura_que_a_dag_usa(carregar):
    modulo = carregar()
    dag = (RAIZ / "dags/snh/data_ingest/minio/minio_transform_dag.py").read_text("utf-8")
    assert "from raw_para_staging import run" in dag
    assert list(inspect.signature(modulo.run).parameters) == [
        "apply",
        "force",
        "limit",
        "pattern",
        "only_ext",
        "max_size_mb",
        "chunksize",
        "bad_lines",
        "prefix",
    ]


def test_cli_roda_como_script(tmp_path):
    # PYTHONPATH vazio: o script tem que achar o pacote e o plugins/ sozinho
    env = {**os.environ, **TEST_ENV, "PYTHONPATH": "", "LAKE_TMPDIR": str(tmp_path)}
    saida = subprocess.run(
        [sys.executable, str(SCRIPTS / "raw_para_staging.py"), "--help"],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert saida.returncode == 0, saida.stderr
    assert "--apply" in saida.stdout and "--bad-lines" in saida.stdout


# run() de ponta a ponta, sem Postgres e sem MinIO


def _xlsx(abas):
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for nome, linhas in abas.items():
        ws = wb.create_sheet(nome)
        for linha in linhas:
            ws.append(linha)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


DADOS_CSV = "ID;NOME\n1;Ana\n2;Bia\n".encode("utf-8")
OBJETOS = {
    "snh/raw/sftp/a/DADOS.csv": DADOS_CSV,
    # gêmeo do DADOS.csv em outra pasta: o texto vence a planilha
    "snh/raw/sharepoint/b/DADOS.xlsx": _xlsx({"Planilha": [["ID"], ["9"]]}),
    "snh/raw/sftp/a/PLAN.xlsx": _xlsx(
        {"Aba 1": [["COD", "VALOR"], ["1", "10"]], "Resumo": [["TOTAL"], ["10"]]}
    ),
    "snh/raw/api/c.json": json.dumps([{"a": 1, "b": {"c": 2}}]).encode("utf-8"),
    "snh/raw/sftp/a/x.zip": b"PK",
    "snh/raw/sftp/a/~$DADOS.csv": b"lixo do Excel",
    "snh/raw/dados_historicos/HIST.csv": DADOS_CSV,
}


def _md5(dados):
    return hashlib.md5(dados).hexdigest()


class MinioFalso:
    def __init__(self, tmpdir):
        self.tmpdir, self.enviados, self.auditoria = tmpdir, {}, {}
        self.sem_mascara: set = set()
        self.listados: list = []
        self.baixados: list = []

    def pronto_para_staging(self, key):
        return key not in self.sem_mascara

    def listar_com_etag(self, prefix):
        self.listados.append(prefix)
        for key, dados in OBJETOS.items():
            if key.startswith(prefix):
                yield key, len(dados), "etag-" + _md5(dados)

    def sample_bytes(self, key):
        return OBJETOS[key][:65536]

    def baixar_para_tempfile(self, key, ext, tmpdir, etag=None):
        # o download também tem que ir para o LAKE_TMPDIR configurado
        assert tmpdir == self.tmpdir
        # e fica preso à versão listada
        assert etag == "etag-" + _md5(OBJETOS[key])
        self.baixados.append(key)
        path = Path(tmpdir) / f"download{ext}"
        path.write_bytes(OBJETOS[key])
        return str(path)

    def upload_arquivo(self, path, key):
        self.enviados[key] = pq.read_table(path)

    def put_object(self, key, dados):
        self.auditoria[key] = dados


@pytest.fixture
def executar(carregar, tmp_path, monkeypatch):
    modulo = carregar()
    minio = MinioFalso(str(tmp_path))
    controle = []
    # o que o lake._staging_log já tem: (raw_key, md5) e (raw_key, etag) convertidos
    banco = {"convertidos": set(), "etags": set(), "etags_gravados": []}
    monkeypatch.setattr(modulo, "ClienteMinio", lambda: minio)
    monkeypatch.setattr(modulo, "_conn_str", lambda: "teste")
    monkeypatch.setattr(modulo, "_criar_control_table", lambda _c: None)
    monkeypatch.setattr(modulo, "_carregar_convertidos", lambda _c: set(banco["convertidos"]))
    monkeypatch.setattr(modulo, "_carregar_etags_convertidos", lambda _c: set(banco["etags"]))
    monkeypatch.setattr(modulo, "_registrar_control", lambda _c, r: controle.append(r))
    monkeypatch.setattr(
        modulo, "_gravar_etag", lambda _c, *args: banco["etags_gravados"].append(args)
    )

    def _executar(sem_mascara=(), convertidos=(), etags=(), **kw):
        minio.sem_mascara = set(sem_mascara)
        banco.update(convertidos=set(convertidos), etags=set(etags), etags_gravados=[])
        minio.baixados.clear()
        return modulo.run(**kw), minio, controle

    _executar.banco = banco

    return _executar


def test_run_converte_cada_formato_e_registra(executar, tmp_path):
    contagem, minio, controle = executar(apply=True)

    assert contagem == {
        "converted": 3,
        "skipped_duplicado": 1,
        "skipped_unsupported": 1,
    }
    assert sorted(minio.enviados) == [
        "snh/staging/sftp/a/DADOS.parquet",
        "snh/staging/sftp/a/PLAN__aba_1.parquet",
        "snh/staging/sftp/a/PLAN__resumo.parquet",
    ]
    dados = minio.enviados["snh/staging/sftp/a/DADOS.parquet"].to_pylist()
    assert [(r["id"], r["nome"]) for r in dados] == [("1", "Ana"), ("2", "Bia")]
    assert {r["_source_file"] for r in dados} == {"DADOS.csv"}
    assert {r["_source_hash"] for r in dados} == {hashlib.md5(DADOS_CSV).hexdigest()}

    # o controle só recebe o que tem hash; a auditoria leva tudo, gêmeo incluso
    assert sorted(r["staging_key"] for r in controle) == sorted(minio.enviados)
    (chave,) = minio.auditoria
    auditoria = pd.read_parquet(io.BytesIO(minio.auditoria[chave]))
    assert sorted(auditoria["status"]) == sorted(
        ["converted"] * 3 + ["skipped_duplicado", "skipped_unsupported"]
    )
    assert "snh/raw/dados_historicos/HIST.csv" not in set(auditoria["raw_key"])
    # nenhum download ou parquet temporário fica para trás
    assert list(tmp_path.iterdir()) == []


def test_objeto_sem_tag_do_mascaramento_fica_fora_da_staging(executar):
    contagem, minio, _ = executar(
        apply=True, only_ext="csv,json", sem_mascara={"snh/raw/sftp/a/DADOS.csv"}
    )

    assert contagem == {"skipped_sem_mascara": 1}
    assert "snh/staging/sftp/a/DADOS.parquet" not in minio.enviados


def test_run_em_dry_run_grava_so_em_staging_dryrun(executar):
    contagem, minio, _ = executar(apply=False, only_ext="csv,json")
    assert contagem == {"dry_run": 1}
    assert sorted(minio.enviados) == ["snh/staging_dryrun/sftp/a/DADOS.parquet"]


def test_filtro_nao_muda_quem_vence_entre_gemeos(executar):
    # só o xlsx no recorte: ele continua perdendo para o csv que ficou de fora
    contagem, minio, _ = executar(apply=True, only_ext="xlsx")
    assert contagem == {"converted": 2, "skipped_duplicado": 1}
    assert "snh/staging/sharepoint/b/DADOS.parquet" not in minio.enviados


def test_run_so_varre_os_canais_do_legado(executar):
    """B1 (#248): a raw das APIs nunca é convertida por cima da staging delas."""
    _, minio, controle = executar(apply=True)
    assert minio.listados == ["snh/raw/sftp/", "snh/raw/sharepoint/"]
    assert not any(k.startswith("snh/staging/api/") for k in minio.enviados)
    assert "snh/raw/api/c.json" not in {r["raw_key"] for r in controle}


def test_prefixo_fora_do_legado_e_recusado(executar):
    with pytest.raises(ValueError, match="fora do legado"):
        executar(apply=True, prefix="snh/raw/fgv/")


# Pulo pelo ETag (#316)

CSV = "snh/raw/sftp/a/DADOS.csv"
ETAG_CSV = "etag-" + hashlib.md5(DADOS_CSV).hexdigest()


def test_mesmo_etag_ja_convertido_nao_baixa(executar):
    contagem, minio, controle = executar(apply=True, only_ext="csv", etags={(CSV, ETAG_CSV)})

    assert contagem == {"skipped_already": 1}
    assert minio.baixados == [] and minio.enviados == {}
    assert controle == [] and executar.banco["etags_gravados"] == []


def test_etag_novo_com_md5_conhecido_so_grava_o_etag(executar):
    # ex.: lake copiado para outro storage: o ETag muda, o conteúdo não
    convertidos = {(CSV, hashlib.md5(DADOS_CSV).hexdigest())}
    contagem, minio, controle = executar(apply=True, only_ext="csv", convertidos=convertidos)

    assert contagem == {"skipped_already": 1}
    assert minio.baixados == [CSV] and minio.enviados == {}
    assert controle == []
    assert executar.banco["etags_gravados"] == [(CSV, hashlib.md5(DADOS_CSV).hexdigest(), ETAG_CSV)]


def test_md5_conhecido_em_dry_run_nao_grava_o_etag(executar):
    convertidos = {(CSV, hashlib.md5(DADOS_CSV).hexdigest())}
    executar(apply=False, only_ext="csv", convertidos=convertidos)

    assert executar.banco["etags_gravados"] == []


def test_conteudo_novo_converte_e_registra_o_etag(executar):
    # o ETag registrado de outra versão não pula a atual
    contagem, minio, controle = executar(apply=True, only_ext="csv", etags={(CSV, "etag-velho")})

    assert contagem == {"converted": 1}
    assert minio.baixados == [CSV]
    assert [(r["raw_key"], r["source_etag"]) for r in controle] == [(CSV, ETAG_CSV)]


def test_force_reconverte_mesmo_com_etag_registrado(executar):
    convertidos = {(CSV, hashlib.md5(DADOS_CSV).hexdigest())}
    contagem, minio, _ = executar(
        apply=True, force=True, only_ext="csv", etags={(CSV, ETAG_CSV)}, convertidos=convertidos
    )

    assert contagem == {"converted": 1}
    assert minio.baixados == [CSV]


def test_sem_tag_do_mascaramento_vence_o_etag(executar):
    contagem, minio, _ = executar(
        apply=True, only_ext="csv", sem_mascara={CSV}, etags={(CSV, ETAG_CSV)}
    )

    assert contagem == {"skipped_sem_mascara": 1}

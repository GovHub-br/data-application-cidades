"""Mascaramento de CSV/TXT direto do MinIO para o MinIO, sem disco."""

import csv
import hashlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import io
import itertools
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.conftest import TEST_ENV, fresh_import

_SEGREDO = "segredo-de-teste"


# the package copies the env at import; nothing else reads it, so it can be undone
with pytest.MonkeyPatch.context() as _mp:
    modulo = fresh_import(_mp, "mascarar_lake", "mascaramento", MASKING_HMAC_SECRET=_SEGREDO)

import cliente_s3  # noqa: E402
from mascaramento import paralelo as mod_paralelo, regras, tabular  # noqa: E402


class _Erro(Exception):
    def __init__(self, codigo: str) -> None:
        super().__init__(codigo)
        self.response = {"Error": {"Code": codigo}}


class _ErroDeRede(Exception):
    """Como os erros de stream do botocore, que vêm com `response = None`."""

    response = None


class _Corpo:
    """Body do get_object; `cair_em` simula a conexão caindo depois de N bytes."""

    def __init__(self, dados: bytes, cair_em: int = -1) -> None:
        self._dados, self._pos, self._cair_em = dados, 0, cair_em

    def read(self, n: int = -1) -> bytes:
        if 0 <= self._cair_em <= self._pos:
            raise _ErroDeRede("conexão caiu")
        fim = len(self._dados) if n < 0 else self._pos + n
        if self._cair_em >= 0:
            fim = min(fim, self._cair_em)
        bloco = self._dados[self._pos : fim]
        self._pos += len(bloco)
        return bloco


class S3Falso:
    def __init__(self) -> None:
        self.objetos: dict = {}
        self.tags: dict = {}
        self.uploads: dict = {}
        self.abortados = 0
        self.multipart_abertos = 0
        self._ids = itertools.count()
        self.quedas: list = []  # offsets em que a leitura em streaming cai
        self.falhar_upload_part = False
        self.ao_ler = None  # chamado a cada get_object do streaming

    def _etag(self, key: str) -> str:
        return '"' + hashlib.md5(self.objetos[key]).hexdigest() + '"'

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self.objetos[Key]), "ETag": self._etag(Key)}

    def get_object(self, Bucket, Key, Range=None, IfMatch=None):
        dados = self.objetos[Key]
        inicio, fim = Range.split("=")[1].split("-") if Range else ("0", "")
        if Range and int(inicio) >= len(dados):  # como o S3: Range fora do objeto
            raise _Erro("InvalidRange")
        if IfMatch is None:  # amostra do cabeçalho
            return {"Body": _Corpo(dados[int(inicio) : int(fim or len(dados)) + 1])}
        if self.ao_ler:
            self.ao_ler(Key)
            dados = self.objetos[Key]
        if IfMatch != self._etag(Key):
            raise _Erro("PreconditionFailed")
        cair_em = self.quedas.pop(0) - int(inicio) if self.quedas else -1
        return {"Body": _Corpo(dados[int(inicio) : int(fim or len(dados) - 1) + 1], cair_em)}

    def create_multipart_upload(self, Bucket, Key):
        upload_id = f"u{next(self._ids)}"
        self.multipart_abertos += 1
        self.uploads[upload_id] = {"key": Key, "partes": {}}
        return {"UploadId": upload_id}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
        if self.falhar_upload_part:
            raise _ErroDeRede("upload caiu")
        self.uploads[UploadId]["partes"][PartNumber] = Body
        return {"ETag": f"e{PartNumber}"}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
        upload = self.uploads.pop(UploadId)
        numeros = [p["PartNumber"] for p in MultipartUpload["Parts"]]
        self.objetos[Key] = b"".join(upload["partes"][n] for n in numeros)

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.uploads.pop(UploadId, None)
        self.abortados += 1

    def upload_part_copy(self, Bucket, Key, UploadId, PartNumber, CopySource):
        self.uploads[UploadId]["partes"][PartNumber] = self.objetos[CopySource["Key"]]
        return {"CopyPartResult": {"ETag": f"c{PartNumber}"}}

    def delete_object(self, Bucket, Key):
        self.objetos.pop(Key, None)
        self.tags.pop(Key, None)

    def get_paginator(self, nome):
        s3 = self

        class _Paginador:
            def paginate(self, Bucket, Prefix):
                chaves = sorted(k for k in s3.objetos if k.startswith(Prefix))
                yield {
                    "Contents": [
                        {"Key": k, "Size": len(s3.objetos[k]), "ETag": s3._etag(k)} for k in chaves
                    ]
                }

        return _Paginador()

    def get_object_tagging(self, Bucket, Key):
        if Key not in self.objetos:
            raise _Erro("NoSuchKey")
        return {"TagSet": self.tags.get(Key, [])}

    def put_object_tagging(self, Bucket, Key, Tagging):
        # como no MinIO do lake: tag só em raw/
        if not Key.startswith("snh/raw/"):
            raise _Erro("AccessDenied")
        self.tags[Key] = Tagging["TagSet"]

    def put_object(self, Bucket, Key, Body):
        # como no S3: o objeto novo não herda as tags do anterior
        self.objetos[Key] = Body
        self.tags.pop(Key, None)


@pytest.fixture
def minio(monkeypatch):
    monkeypatch.setattr(cliente_s3.time, "sleep", lambda _: None)
    cliente = cliente_s3.ClienteS3.__new__(cliente_s3.ClienteS3)
    cliente.s3 = S3Falso()
    cliente.bucket = "teste"
    return cliente


KEY = "snh/raw/sftp/fabrica/GEFUS/CadUnico/PESSOA.TXT"

# cp1252 com acento, campo com delimitador e com quebra de linha, CRLF e CPF formatado
CONTEUDO = (
    "NU_CPF_PESSOA;NO_PESSOA;DT_NASC_PESSOA;NU_IDENTIDADE_PESSOA;DS_MOTIVO\r\n"
    '123.456.789-09;José da Conceição;01/02/1980;12345;"tem ; dentro"\r\n'
    '00012345678;Maria;;;"duas\r\nlinhas"\r\n'
    ";;03/04/1990;;sem identificador\r\n"
).encode("cp1252")


def _via_arquivo(tmp_path: Path, conteudo: bytes) -> bytes:
    src, dst = tmp_path / "src.txt", tmp_path / "dst.txt"
    src.write_bytes(conteudo)
    tabular._mascarar_tabular(str(src), str(dst), ";", "\r\n", False, "cp1252")
    return dst.read_bytes()


def _processar(minio, apply=True, masked_hashes=None):
    return modulo.processar_objeto(minio, "", KEY, "exec-teste", apply, masked_hashes or set())


def test_stream_gera_os_mesmos_bytes_que_o_caminho_em_disco(minio, tmp_path):
    minio.s3.objetos[KEY] = CONTEUDO

    rec = _processar(minio)

    assert rec["status"] == "masked"
    assert minio.s3.objetos[KEY] == _via_arquivo(tmp_path, CONTEUDO)
    assert rec["registros_total"] == 3
    assert rec["registros_alterados"] == 2
    assert {c["column"] for c in rec["masked_columns"]} == {
        "NU_CPF_PESSOA",
        "NO_PESSOA",
        "NU_IDENTIDADE_PESSOA",
    }


def test_stream_mascara_e_preserva_o_resto(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    _processar(minio)

    texto = minio.s3.objetos[KEY].decode("cp1252")
    linhas = list(csv.reader(io.StringIO(texto, newline=""), delimiter=";"))
    assert linhas[0] == [
        "NU_CPF_PESSOA",
        "NO_PESSOA",
        "DT_NASC_PESSOA",
        "NU_IDENTIDADE_PESSOA",
        "DS_MOTIVO",
    ]
    cpf, nome, nasc, rg, motivo = linhas[1]
    assert cpf == regras._hmac_token("12345678909")
    assert (nome, rg) == ("***", "***")
    assert (nasc, motivo) == ("01/02/1980", "tem ; dentro")
    assert linhas[2][4] == "duas\r\nlinhas"
    assert linhas[3] == ["", "", "03/04/1990", "", "sem identificador"]


def test_stream_registra_hashes_e_tag(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    rec = _processar(minio)

    assert rec["hash_before"] == hashlib.md5(CONTEUDO).hexdigest()
    assert rec["hash_after"] == hashlib.md5(minio.s3.objetos[KEY]).hexdigest()
    assert minio.esta_mascarado(KEY)
    assert not minio.s3.uploads


def test_dry_run_grava_previa_e_nao_toca_o_raw(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    rec = _processar(minio, apply=False)

    assert rec["status"] == "dry_run"
    assert minio.s3.objetos[KEY] == CONTEUDO
    previa = "snh/masked_dryrun/" + KEY[len("snh/raw/") :]
    assert hashlib.md5(minio.s3.objetos[previa]).hexdigest() == rec["hash_after"]
    assert not minio.esta_mascarado(KEY)


def test_sem_pii_nao_reescreve_e_hash_cobre_o_arquivo_todo(minio):
    conteudo = b"CO_IBGE;QT_UNIDADES\n" + b"5300108;10\n" * 50000
    minio.s3.objetos[KEY] = conteudo

    rec = _processar(minio)

    assert rec["status"] == "skipped_no_pii"
    assert minio.s3.objetos[KEY] == conteudo
    assert rec["hash_before"] == hashlib.md5(conteudo).hexdigest()
    assert rec["hash_after"] is None
    assert not minio.s3.uploads


def test_hash_ja_mascarado_aborta_sem_reescrever(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    rec = _processar(minio, masked_hashes={hashlib.md5(CONTEUDO).hexdigest()})

    assert rec["status"] == "skipped_already"
    assert rec["hash_before"] == hashlib.md5(CONTEUDO).hexdigest()
    assert minio.s3.objetos[KEY] == CONTEUDO
    # cópia de arquivo já mascarado não pode pagar o mascaramento e o envio inteiros
    assert minio.s3.multipart_abertos == 0


def test_falha_no_upload_mantem_o_original(minio):
    minio.s3.objetos[KEY] = CONTEUDO
    minio.s3.falhar_upload_part = True

    rec = _processar(minio)

    assert rec["status"] == "error"
    assert minio.s3.objetos[KEY] == CONTEUDO
    assert not minio.s3.uploads
    assert minio.s3.abortados == 1
    assert not minio.esta_mascarado(KEY)


def test_leitura_retoma_depois_de_queda(minio, tmp_path):
    minio.s3.objetos[KEY] = CONTEUDO
    minio.s3.quedas = [10, 70, 71]

    rec = _processar(minio)

    assert rec["status"] == "masked"
    assert minio.s3.objetos[KEY] == _via_arquivo(tmp_path, CONTEUDO)
    assert rec["hash_before"] == hashlib.md5(CONTEUDO).hexdigest()


def test_objeto_alterado_durante_a_leitura_falha(minio):
    minio.s3.objetos[KEY] = CONTEUDO
    minio.s3.quedas = [10]
    leituras = []

    def trocar_na_segunda(key):
        leituras.append(key)
        if len(leituras) == 2:
            minio.s3.objetos[KEY] = CONTEUDO + b"x;y;z;w;v\r\n"

    minio.s3.ao_ler = trocar_na_segunda

    rec = _processar(minio)

    assert rec["status"] == "error"
    assert minio.s3.objetos[KEY] == CONTEUDO + b"x;y;z;w;v\r\n"
    assert not minio.s3.uploads


def test_arquivo_sem_cabecalho_mascara_a_primeira_linha(minio, monkeypatch):
    minio.s3.objetos[KEY] = b"A;B;12345678909\nC;D;98765432100\n"
    monkeypatch.setitem(regras.COLUNAS_POR_POSICAO, KEY, {2: "cpf"})

    rec = _processar(minio)

    linhas = minio.s3.objetos[KEY].decode().splitlines()
    assert rec["status"] == "masked"
    assert rec["registros_total"] == 2
    assert linhas == [
        f"A;B;{regras._hmac_token('12345678909')}",
        f"C;D;{regras._hmac_token('98765432100')}",
    ]


def test_escritor_divide_em_partes_e_so_publica_no_fim(minio):
    minio.s3.objetos["k"] = b"antigo"
    escritor = cliente_s3.EscritorMultipart(minio.s3, "teste", "k", tamanho_parte=4)

    escritor.write(b"0123456789")
    assert minio.s3.objetos["k"] == b"antigo"
    escritor.concluir()

    assert minio.s3.objetos["k"] == b"0123456789"
    assert escritor.md5.hexdigest() == hashlib.md5(b"0123456789").hexdigest()


def test_parte_respeita_limite_de_partes(minio):
    pequeno = minio.abrir_escrita("a", tamanho_estimado=10)
    grande = minio.abrir_escrita("b", tamanho_estimado=1000 * 1024**3)

    assert pequeno._tamanho_parte == 64 * 1024 * 1024
    assert 1000 * 1024**3 / grande._tamanho_parte <= 9000


def test_lote_que_nao_rele_igual_derruba(monkeypatch):
    saida = io.StringIO()
    lote = tabular._LoteVerificado(saida, ";", csv.QUOTE_MINIMAL, "\n")
    # writer com outro delimitador: a releitura por ";" não volta igual
    lote._writer = csv.writer(lote._buf, delimiter=",", lineterminator="\n")
    lote.writerow(["a", "b"])

    with pytest.raises(ValueError, match="round-trip"):
        lote.descarregar()
    assert saida.getvalue() == ""


def test_upload_abortado_por_fora_falha_sem_retentar(minio):
    minio.s3.objetos[KEY] = CONTEUDO
    tentativas = []

    def sumir(**kw):
        tentativas.append(kw["PartNumber"])
        raise _Erro("NoSuchUpload")

    minio.s3.upload_part = sumir

    rec = _processar(minio)

    assert rec["status"] == "error"
    assert tentativas == [1]
    assert minio.s3.objetos[KEY] == CONTEUDO


def test_escritor_abortado_recusa_novas_escritas(minio):
    escritor = cliente_s3.EscritorMultipart(minio.s3, "teste", "k", tamanho_parte=4)
    escritor.abortar()

    with pytest.raises(IOError):
        escritor.write(b"0123")


# Modo paralelo. Threads no lugar dos processos: o S3 falso vive na memória do teste.
CADUNICO = b"NU_CPF_PESSOA;NO_PESSOA;DT_NASC_PESSOA;CO_SEXO\n" + b"".join(
    f"{i:011d};NOME {i};01/02/19{i % 100:02d};{i % 2}\n".encode() for i in range(3000)
)


@pytest.fixture
def paralelo(minio, monkeypatch):
    @contextmanager
    def pool_de_threads(n):
        with ThreadPoolExecutor(n) as pool:
            yield pool

    monkeypatch.setattr(mod_paralelo, "_pool", pool_de_threads)
    monkeypatch.setattr(mod_paralelo, "_cliente", lambda: minio)
    monkeypatch.setattr(mod_paralelo, "PROCESSOS", 3)
    monkeypatch.setattr(mod_paralelo, "PARALELO_MIN", 1)
    monkeypatch.setattr(mod_paralelo, "PEDACO", 10_000)
    return minio


def _via_arquivo_lf(tmp_path: Path, conteudo: bytes) -> bytes:
    src, dst = tmp_path / "src.txt", tmp_path / "dst.txt"
    src.write_bytes(conteudo)
    tabular._mascarar_tabular(str(src), str(dst), ";", "\n", False, "utf-8")
    return dst.read_bytes()


def _pedacos(minio):
    return [k for k in minio.s3.objetos if k.startswith(mod_paralelo.PEDACOS_PREFIX)]


def test_paralelo_gera_os_mesmos_bytes_que_o_sequencial(paralelo, tmp_path, caplog):
    paralelo.s3.objetos[KEY] = CADUNICO

    with caplog.at_level("INFO"):
        rec = _processar(paralelo)

    assert "pedaços em 3 processos" in caplog.text
    assert rec["status"] == "masked"
    assert paralelo.s3.objetos[KEY] == _via_arquivo_lf(tmp_path, CADUNICO)
    assert rec["registros_total"] == 3000
    assert rec["registros_alterados"] == 3000
    assert rec["hash_before"] == hashlib.md5(CADUNICO).hexdigest()
    assert rec["hash_after"] == hashlib.md5(paralelo.s3.objetos[KEY]).hexdigest()
    assert paralelo.esta_mascarado(KEY)
    assert not _pedacos(paralelo)
    assert not paralelo.s3.uploads


def test_cortes_caem_logo_apos_fim_de_linha(paralelo):
    paralelo.s3.objetos[KEY] = CADUNICO

    cortes = mod_paralelo._cortes(paralelo, KEY, len(CADUNICO), 7)

    assert cortes[0] == 0 and cortes[-1] == len(CADUNICO)
    assert cortes == sorted(set(cortes))
    assert all(CADUNICO[c - 1 : c] == b"\n" for c in cortes[1:-1])


def test_paralelo_com_aspas_cai_no_sequencial(paralelo, tmp_path):
    # aspas longe do início: a amostra não vê, um dos pedaços sim
    conteudo = CADUNICO + b'99999999999;"NOME; COM ASPAS";01/01/2000;1\n'
    paralelo.s3.objetos[KEY] = conteudo

    rec = _processar(paralelo)

    assert rec["status"] == "masked"
    assert paralelo.s3.objetos[KEY] == _via_arquivo_lf(tmp_path, conteudo)
    assert not _pedacos(paralelo)


def test_paralelo_retoma_so_os_pedacos_que_faltaram(paralelo, tmp_path, monkeypatch):
    paralelo.s3.objetos[KEY] = CADUNICO
    original = paralelo.s3.upload_part
    enviados = []

    def falhar_no_ultimo(**kw):
        if kw["Key"].endswith(f"-{len(CADUNICO)}"):
            raise _Erro("NoSuchUpload")
        enviados.append(kw["Key"])
        return original(**kw)

    monkeypatch.setattr(paralelo.s3, "upload_part", falhar_no_ultimo)
    rec = _processar(paralelo)

    assert rec["status"] == "error"
    assert paralelo.s3.objetos[KEY] == CADUNICO
    prontos = _pedacos(paralelo)
    assert prontos

    enviados.clear()
    monkeypatch.setattr(paralelo.s3, "upload_part", original)
    monkeypatch.setattr(
        paralelo.s3,
        "upload_part",
        lambda **kw: enviados.append(kw["Key"]) or original(**kw),
    )
    rec = _processar(paralelo)

    assert rec["status"] == "masked"
    assert paralelo.s3.objetos[KEY] == _via_arquivo_lf(tmp_path, CADUNICO)
    assert not set(enviados) & set(prontos)
    assert not _pedacos(paralelo)


def test_paralelo_sem_cabecalho_mascara_a_primeira_linha(paralelo, monkeypatch):
    linhas = b"".join(f"A;B;{i:011d}\n".encode() for i in range(2000))
    paralelo.s3.objetos[KEY] = linhas
    monkeypatch.setitem(regras.COLUNAS_POR_POSICAO, KEY, {2: "cpf"})

    rec = _processar(paralelo)

    saida = paralelo.s3.objetos[KEY].decode().splitlines()
    assert rec["status"] == "masked"
    assert rec["registros_total"] == 2000
    assert saida[0] == f"A;B;{regras._hmac_token('0')}"
    assert saida[1999] == f"A;B;{regras._hmac_token('1999')}"


def test_paralelo_ja_mascarado_nao_reescreve(paralelo):
    paralelo.s3.objetos[KEY] = CADUNICO

    rec = _processar(paralelo, masked_hashes={hashlib.md5(CADUNICO).hexdigest()})

    assert rec["status"] == "skipped_already"
    assert paralelo.s3.objetos[KEY] == CADUNICO
    assert not _pedacos(paralelo)
    assert paralelo.s3.multipart_abertos == 0


def test_paralelo_dry_run_nao_toca_o_raw(paralelo):
    paralelo.s3.objetos[KEY] = CADUNICO

    rec = _processar(paralelo, apply=False)

    assert rec["status"] == "dry_run"
    assert paralelo.s3.objetos[KEY] == CADUNICO
    assert "snh/masked_dryrun/" + KEY[len("snh/raw/") :] in paralelo.s3.objetos


def test_arquivo_pequeno_fica_no_sequencial(paralelo, monkeypatch):
    monkeypatch.setattr(mod_paralelo, "PARALELO_MIN", len(CADUNICO) + 1)
    paralelo.s3.objetos[KEY] = CADUNICO
    chamado = []
    monkeypatch.setattr(mod_paralelo, "_pool", lambda n: chamado.append(n))

    rec = _processar(paralelo)

    assert rec["status"] == "masked"
    assert not chamado


def test_leitor_para_no_fim_do_intervalo_mesmo_se_o_servidor_mandar_mais(minio):
    minio.s3.objetos["k"] = b"0123456789"
    minio.s3.get_object = lambda **kw: {"Body": _Corpo(b"3456789")}
    leitor = minio.abrir_leitura("k", inicio=3, fim=6)

    assert io.BufferedReader(leitor).read() == b"345"


# Execução pela DAG


def _rec(status, hash_before=None):
    rec = modulo._novo_registro("exec-teste", KEY)
    rec.update(status=status, hash_before=hash_before)
    return rec


@pytest.mark.parametrize("status", ["skipped_no_pii", "skipped_no_header", "skipped_unsupported"])
def test_triagem_libera_a_staging_sem_marcar_como_mascarado(minio, status):
    minio.s3.objetos[KEY] = CONTEUDO

    modulo._marcar_resultado(minio, KEY, "exec-teste", _rec(status))

    assert minio.pronto_para_staging(KEY)
    assert not minio.esta_mascarado(KEY)


def test_ja_mascarado_sem_tag_ganha_a_tag_de_volta(minio):
    # objeto copiado na reorganização do lake perde a tag, mas o conteúdo já é a máscara
    minio.s3.objetos[KEY] = CONTEUDO

    modulo._marcar_resultado(minio, KEY, "exec-teste", _rec("skipped_already", "abc"))

    assert minio.esta_mascarado(KEY)
    assert {"Key": "masked_hash", "Value": "abc"} in minio.get_tagging(KEY)


@pytest.mark.parametrize(
    "status", ["error", "dry_run", "mdb_mascara_na_staging", "skipped_invalid"]
)
def test_sem_mascara_nao_libera_a_staging(minio, status):
    minio.s3.objetos[KEY] = CONTEUDO

    modulo._marcar_resultado(minio, KEY, "exec-teste", _rec(status))

    assert not minio.pronto_para_staging(KEY)


def test_triagem_grava_a_versao_das_regras(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    modulo._marcar_resultado(minio, KEY, "exec-teste", _rec("skipped_no_pii"))

    assert minio.tags(KEY)["regras"] == modulo.VERSAO_REGRAS


def test_regravar_o_objeto_volta_a_bloquear_a_staging(minio):
    minio.s3.objetos[KEY] = CONTEUDO
    modulo._marcar_resultado(minio, KEY, "exec-teste", _rec("skipped_no_pii"))

    minio.s3.put_object(Bucket="teste", Key=KEY, Body=CONTEUDO)

    assert not minio.pronto_para_staging(KEY)


def test_dag_mascara_em_processo_proprio():
    # importado na task, o spawn do modo paralelo reexecuta o binário do Airflow
    dag = (Path(__file__).parents[1] / "dags/snh/data_ingest/lake/lake_transform_dag.py").read_text(
        "utf-8"
    )
    assert "from mascarar_lake import" not in dag
    assert "scripts/mascarar_lake.py" in dag
    assert "check=True" in dag


def test_log_separa_info_e_aviso_sem_artefatos_locais():
    # o Airflow rotula pelo canal: stderr vira ERROR, então só aviso e erro vão para lá
    scripts = Path(__file__).parents[1] / "scripts"
    codigo = (
        f"import sys, logging; sys.path.insert(0, {str(scripts)!r}); "
        "import mascaramento.config; l = logging.getLogger('x'); "
        "l.info('linha info'); l.warning('linha aviso'); l.error('linha erro')"
    )
    env = {**os.environ, **TEST_ENV, "LAKE_LOCAL_ARTIFACTS": "0"}
    saida = subprocess.run(
        [sys.executable, "-c", codigo],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert saida.returncode == 0, saida.stderr
    assert saida.stdout.count("linha info") == 1
    assert "linha aviso" not in saida.stdout and "linha erro" not in saida.stdout
    assert saida.stderr.count("linha aviso") == 1
    assert saida.stderr.count("linha erro") == 1
    assert "linha info" not in saida.stderr


def test_mascara_so_varre_os_canais_do_legado(monkeypatch):
    """B1 (#248): a máscara do legado não lista a raw das APIs."""
    listados = []

    class _Minio:
        def listar_objetos(self, prefix):
            listados.append(prefix)
            return iter(())

    monkeypatch.setattr(modulo, "ClienteS3", _Minio)
    for nome in ("_conn_str", "_criar_control_table", "_carregar_masked_hashes"):
        if hasattr(modulo, nome):
            monkeypatch.setattr(modulo, nome, lambda *_a: set())
    modulo.run(apply=False)
    assert listados == ["snh/raw/sftp/", "snh/raw/sharepoint/"]
    with pytest.raises(ValueError, match="fora do legado"):
        modulo.run(apply=False, prefix="snh/raw/ibge/")


@pytest.fixture
def run_isolado(minio, monkeypatch):
    """`run` com o lake falso e sem banco: só o laço e a contagem (B2)."""
    minio.s3.objetos[KEY] = CONTEUDO
    for nome in ("_criar_control_table", "_registrar_control", "_gravar_auditoria",
                 "_marcar_resultado", "_avisar_mascaramento_sem_prova"):  # fmt: skip
        monkeypatch.setattr(modulo, nome, lambda *a, **k: None)
    monkeypatch.setattr(modulo, "_conn_str", lambda: "")
    monkeypatch.setattr(modulo, "_carregar_masked_hashes", lambda conn: set())
    monkeypatch.setattr(modulo, "ClienteS3", lambda: minio)
    return minio


def test_erro_de_mascara_falha_a_execucao(run_isolado, monkeypatch):
    def falha(minio, conn, key, execution_id, apply, hashes):
        rec = modulo._novo_registro(execution_id, key)
        rec.update(status="error", error_message="quebrou", hash_before=None)
        return rec

    monkeypatch.setattr(modulo, "processar_objeto", falha)
    with pytest.raises(RuntimeError, match="1 objeto"):
        modulo.run(apply=True)


def test_tag_ilegivel_nao_remascara_e_falha(run_isolado, monkeypatch):
    def ilegivel(key):
        raise _Erro("InternalError")

    chamado = []
    monkeypatch.setattr(run_isolado, "get_tagging", ilegivel)
    monkeypatch.setattr(modulo, "processar_objeto", lambda *a: chamado.append(a))
    with pytest.raises(RuntimeError):
        modulo.run(apply=True)
    assert not chamado  # sem saber se já foi mascarado, não mascara de novo


# Conteúdo que não é o que a extensão diz


KEY_XLSX = "snh/raw/sharepoint/Canal/planilha.xlsx"


def test_amostra_de_objeto_vazio_vem_vazia(minio):
    minio.s3.objetos[KEY] = b""

    assert minio.sample_bytes(KEY) == b""


def test_amostra_propaga_outros_erros(minio):
    with pytest.raises(KeyError):  # objeto inexistente no S3 falso
        minio.sample_bytes(KEY)


def test_objeto_vazio_e_invalido_sem_erro(minio):
    minio.s3.objetos[KEY] = b""

    rec = _processar(minio)

    assert rec["status"] == "skipped_invalid"
    assert rec["error_message"] == "objeto vazio"


@pytest.mark.parametrize(
    "conteudo, tipo",
    [
        (b"%PDF-1.4\n%\xe2\xe3", "PDF"),
        (b'[{"@odata.etag": "x"}]', "JSON"),
        (b"\n<html><body>erro</body></html>", "HTML/XML"),
        (b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", "Excel antigo/OLE2"),
        (b"\x01\x02\x03\x04", "assinatura 01020304"),
    ],
)
def test_xlsx_que_nao_e_zip_e_invalido_sem_baixar(minio, conteudo, tipo):
    minio.s3.objetos[KEY_XLSX] = conteudo
    minio.baixar_para_tempfile = lambda *a, **k: pytest.fail("não devia baixar")

    rec = modulo.processar_objeto(minio, "", KEY_XLSX, "exec-teste", True, set())

    assert rec["status"] == "skipped_invalid"
    assert rec["error_message"] == f"conteúdo não é xlsx ({tipo})"
    assert not minio.pronto_para_staging(KEY_XLSX)


@pytest.mark.parametrize(
    "ext, amostra", [(".xlsx", b"PK\x03\x04resto"), (".csv", b"%PDF;b\n1;2\n"), (".txt", b"[a]")]
)
def test_conteudo_coerente_segue_para_a_avaliacao(ext, amostra):
    assert modulo._conteudo_invalido(ext, amostra) is None


def test_invalido_nao_falha_a_execucao(run_isolado):
    run_isolado.s3.objetos[KEY] = b""

    assert modulo.run(apply=True) == {"skipped_invalid": 1}


# Pulo pela triagem (#313)


def _triagem(regras):
    tags = [{"Key": "triagem", "Value": "skipped_no_pii"}, {"Key": "execution_id", "Value": "x"}]
    if regras is not None:
        tags.append({"Key": "regras", "Value": regras})
    return tags


@pytest.fixture
def avaliados(run_isolado, monkeypatch):
    """Keys que o `run` mandou avaliar de novo (baixar e procurar PII)."""
    chaves = []

    def avaliar(minio, conn, key, execution_id, apply, hashes):
        chaves.append(key)
        rec = modulo._novo_registro(execution_id, key)
        rec["status"] = "skipped_no_pii"
        return rec

    monkeypatch.setattr(modulo, "processar_objeto", avaliar)
    return chaves


def test_sem_pii_com_as_mesmas_regras_nao_e_reavaliado(run_isolado, avaliados):
    run_isolado.s3.tags[KEY] = _triagem(modulo.VERSAO_REGRAS)

    assert modulo.run(apply=True) == {"skipped_no_pii": 1}
    assert avaliados == []


@pytest.mark.parametrize("regras", ["versao-antiga", None], ids=["regras_novas", "sem_tag_regras"])
def test_sem_pii_com_outras_regras_e_reavaliado(run_isolado, avaliados, regras):
    run_isolado.s3.tags[KEY] = _triagem(regras)

    modulo.run(apply=True)

    assert avaliados == [KEY]


def test_sem_pii_regravado_e_reavaliado(run_isolado, avaliados):
    run_isolado.s3.tags[KEY] = _triagem(modulo.VERSAO_REGRAS)
    run_isolado.s3.put_object(Bucket="teste", Key=KEY, Body=CONTEUDO)

    modulo.run(apply=True)

    assert avaliados == [KEY]


def test_force_reavalia_o_ja_triado(run_isolado, avaliados):
    run_isolado.s3.tags[KEY] = _triagem(modulo.VERSAO_REGRAS)

    modulo.run(apply=True, force=True)

    assert avaliados == [KEY]


@pytest.mark.parametrize("status", ["skipped_no_header", "skipped_unsupported"])
def test_outras_triagens_continuam_reavaliadas(run_isolado, avaliados, status):
    tags = _triagem(modulo.VERSAO_REGRAS)
    tags[0]["Value"] = status
    run_isolado.s3.tags[KEY] = tags

    modulo.run(apply=True)

    assert avaliados == [KEY]


# Download preso a uma versão (#316)


def test_listagem_traz_o_etag_sem_aspas(minio):
    minio.s3.objetos[KEY] = CONTEUDO

    assert list(minio.listar_com_etag("snh/raw/")) == [
        (KEY, len(CONTEUDO), hashlib.md5(CONTEUDO).hexdigest())
    ]
    assert list(minio.listar_objetos("snh/raw/")) == [(KEY, len(CONTEUDO))]


def _parcial_de_outra_versao(minio, tmp_path, versao_antiga, gravar_etag):
    """Deixa no disco o .part de uma execução anterior, como se o download tivesse caído."""
    minio.s3.objetos[KEY] = versao_antiga
    # a conexão cai sempre no meio do arquivo, até esgotar as 20 retomadas
    minio.s3.quedas = [len(versao_antiga) // 2] * 20
    with pytest.raises(_ErroDeRede):
        minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path))
    (part,) = tmp_path.glob("*.part")
    if not gravar_etag:
        (tmp_path / (part.name + ".etag")).unlink()
    return part


@pytest.mark.parametrize("gravar_etag", [True, False], ids=["part_com_etag", "part_sem_etag"])
def test_part_de_versao_anterior_e_descartado(minio, tmp_path, gravar_etag):
    # muda antes do ponto da queda: o parcial antigo misturado sairia diferente do atual
    antigo = CONTEUDO.replace(b"NU_CPF_PESSOA", b"NU_CPF_ANTIGO")
    part = _parcial_de_outra_versao(minio, tmp_path, antigo, gravar_etag)
    assert 0 < part.stat().st_size < len(antigo)

    minio.s3.objetos[KEY] = CONTEUDO  # regravado entre as execuções, mesmo tamanho
    minio.s3.quedas = []
    caminho = minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path))

    assert Path(caminho).read_bytes() == CONTEUDO
    assert sorted(p.name for p in tmp_path.iterdir()) == [Path(caminho).name]


def test_download_retoma_o_part_da_mesma_versao(minio, tmp_path):
    _parcial_de_outra_versao(minio, tmp_path, CONTEUDO, gravar_etag=True)
    lidos = []
    minio.s3.ao_ler = lidos.append
    minio.s3.quedas = []

    caminho = minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path))

    assert Path(caminho).read_bytes() == CONTEUDO
    assert lidos == [KEY]  # um pedido só, do meio para o fim


def test_objeto_que_muda_depois_da_listagem_nao_e_baixado(minio, tmp_path):
    minio.s3.objetos[KEY] = CONTEUDO
    ((_, _, etag_listado),) = minio.listar_com_etag("snh/raw/")
    minio.s3.objetos[KEY] = CONTEUDO + b"linha nova\r\n"

    with pytest.raises(RuntimeError, match="mudou desde a listagem"):
        minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path), etag=etag_listado)

    # a execução seguinte lista o ETag novo e baixa o conteúdo novo
    ((_, _, etag_novo),) = minio.listar_com_etag("snh/raw/")
    caminho = minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path), etag=etag_novo)
    assert Path(caminho).read_bytes() == CONTEUDO + b"linha nova\r\n"


def test_objeto_que_muda_no_meio_do_download_falha_sem_deixar_parcial(minio, tmp_path):
    minio.s3.objetos[KEY] = CONTEUDO

    def regrava(key):
        minio.s3.objetos[key] = CONTEUDO.upper()

    minio.s3.ao_ler = regrava

    with pytest.raises(_Erro, match="PreconditionFailed"):
        minio.baixar_para_tempfile(KEY, ".txt", str(tmp_path))
    assert list(tmp_path.iterdir()) == []

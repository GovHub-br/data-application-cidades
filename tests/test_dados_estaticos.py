"""Dados estáticos postos à mão no raw e a `dados_estaticos_dag` que os converte."""

import re
from pathlib import Path

import pytest

from plugins.datalake import contract, estaticos
from tests.conftest import fresh_import
from tests.test_api_ingestion_fgv import FakeS3

LOAD = "20261211T120000Z"


def ds(path, dag=estaticos.DAG_ID, pattern=r".+\.csv", columns=()):
    return contract.Dataset(
        source="s", name="x", path=path, file_pattern=re.compile(pattern), dag=dag,
        columns=columns,
    )  # fmt: skip


DATASETS = [
    ds("snh/staging/conjuntura_manual/dados_mensais/*.parquet"),
    ds("snh/staging/portarias/nova/*.parquet"),
    ds("snh/staging/portarias/velha/*.parquet"),
    ds("snh/staging/fgv/icst/*.parquet", dag="icst_ingest_dag"),
    ds("snh/staging/sharepoint/x.parquet", dag=None),
]


def chave(grupo, tabela="t", load=LOAD):
    return f"snh/raw/{grupo}/{tabela}/load_id={load}/{tabela}.csv"


def test_grupos_sao_os_dos_contratos_desta_dag():
    assert estaticos.grupos(DATASETS) == ["conjuntura_manual", "portarias"]


def test_escolher_vazio_e_todos_e_grupo_desconhecido_e_erro():
    assert estaticos.escolher([], DATASETS) == ["conjuntura_manual", "portarias"]
    assert estaticos.escolher(["portarias/", " "], DATASETS) == ["portarias"]
    with pytest.raises(ValueError, match="fgv"):
        estaticos.escolher(["fgv"], DATASETS)


def test_finalizadas_vale_o_ultimo_estado_de_cada_chave():
    controle = [
        {"raw_key": "a", "status": "error", "created_at": 1},
        {"raw_key": "a", "status": "converted", "created_at": 2},
        {"raw_key": "b", "status": "converted", "created_at": 1},
        {"raw_key": "b", "status": "error", "created_at": 2},
        {"raw_key": "c", "status": "quarantined", "created_at": 1},
        {"raw_key": "d", "status": "uncataloged", "created_at": 1},
    ]
    assert estaticos.finalizadas(controle) == {"a", "c"}


def test_pendentes_so_cargas_novas_dos_grupos_escolhidos():
    novo, feito = chave("portarias", "nova"), chave("portarias", "velha")
    chaves = [
        novo,
        feito,
        "snh/raw/portarias/Portaria_354_compilada.csv",  # solto, de antes das pastas load_id=
        chave("conjuntura_manual", "dados_mensais"),  # grupo não escolhido
        chave("fgv", "icst"),
    ]
    keys, erros, de_fora = estaticos.pendentes(chaves, ["portarias"], {feito}, DATASETS)
    assert keys == [novo] and not erros and de_fora == 0


def test_pendentes_so_pega_o_arquivo_cujo_contrato_e_desta_dag():
    """A pasta ibge/ é também da ibge_ingest_dag, e a cópia guardada não tem contrato."""
    datasets = [
        ds("snh/staging/ibge/api_ibge_uf/*.parquet", pattern=r"api_ibge_uf\.csv"),
        ds("snh/staging/ibge/sinapi/*.parquet", dag="ibge_ingest_dag", pattern=r"sinapi\.json"),
    ]
    nosso = chave("ibge", "api_ibge_uf")
    da_api = f"snh/raw/ibge/sinapi/load_id={LOAD}/sinapi.json"
    copia = chave("ibge", "sinapi_copia_postgres")
    keys, erros, de_fora = estaticos.pendentes([nosso, da_api, copia], ["ibge"], set(), datasets)
    assert keys == [nosso] and not erros and de_fora == 2


def test_chaves_forcadas_passam_mesmo_ja_feitas_e_as_de_fora_viram_erro():
    feito = chave("portarias", "velha")
    sem_contrato = chave("portarias", "sem_contrato")
    keys, erros, _ = estaticos.pendentes(
        [], ["portarias"], {feito}, DATASETS[:3], [feito, chave("fgv", "icst"), sem_contrato]
    )
    assert keys == [feito]
    assert sorted(e.split(":")[0] for e in erros) == [chave("fgv", "icst"), sem_contrato]


def test_contratos_dos_dados_estaticos_casam_com_o_raw():
    """Cada dado da DAG é achado pelo caminho que o upload usa, e por nenhum outro contrato."""
    datasets = contract.load()
    meus = [d for d in datasets if d.dag == estaticos.DAG_ID]
    assert estaticos.grupos(datasets) == ["conjuntura_manual", "entidades_fds", "ibge", "portarias"]
    for d in meus:
        grupo, tabela = d.folder.split("/")
        assert contract.match(chave(grupo, tabela), datasets) == d


def test_o_source_dos_dados_estaticos_cobre_todas_as_cargas():
    """Sem `load_id=*/`, o `fonte_lake` não acharia arquivo (o `*` não atravessa pastas) e o
    model cairia em FONTE AUSENTE; a prata escolhe a carga com `ultima_carga()`."""
    meus = [d for d in contract.load() if d.dag == estaticos.DAG_ID]
    assert len(meus) == 33
    for d in meus:
        assert d.path == f"snh/staging/{d.folder}/load_id=*/*.parquet", d.path


def test_a_pasta_da_carga_nao_conta_para_casar_com_o_contrato():
    com = ds("snh/staging/portarias/nova/load_id=*/*.parquet", pattern=r"nova\.csv")
    sem = ds("snh/staging/portarias/nova/*.parquet", pattern=r"nova\.csv")
    assert com.folder == sem.folder == "portarias/nova"
    assert contract.match(chave("portarias", "nova"), [com]) is com


@pytest.mark.parametrize(
    "tabela, arquivo",
    [
        ("rural_portaria_selecao_354_2024", "Portaria_354_compilada_18_11_2025_atualizada1.csv"),
        ("rural_portaria_selecao_697_2026", "PortariaMCID_697_2026_compilada.csv"),
        ("fds_portaria_selecao_698_2026", "20260713_PORTARIAMCIDN698_2026_COMPILADA.csv"),
    ],
)
def test_anexo_compilado_casa_com_o_nome_original_do_arquivo(tabela, arquivo):
    """A raw guarda o arquivo como foi entregue: a versão compilada nova vem com outro nome."""
    dataset = contract.match(
        f"snh/raw/portarias/{tabela}/load_id={LOAD}/{arquivo}", contract.load()
    )
    assert dataset is not None and dataset.name == tabela


def test_a_pasta_ibge_continua_da_api_e_a_copia_fica_sem_contrato():
    datasets = contract.load()
    da_api = contract.match(f"snh/raw/ibge/sinapi/load_id={LOAD}/sinapi.json", datasets)
    assert da_api is not None and da_api.dag != estaticos.DAG_ID
    copia = f"snh/raw/ibge/sinapi_copia_postgres/load_id={LOAD}/sinapi_copia_postgres.csv"
    assert contract.match(copia, datasets) is None


# a conversão (estaticos.listar/converter/relatorio), pela DAG e pelo script


class LakeFake:
    """O que a conversão chama do ClienteS3, sobre os objetos do FakeS3 do controle."""

    def __init__(self, s3, tmp_path):
        self.s3, self.tmp = s3, tmp_path

    def sample_bytes(self, key, n=65536, inicio=0):
        return self.s3.objects[key][0][inicio : inicio + n]

    def baixar_para_tempfile(self, key, suffix="", tmpdir=None, etag=None):
        path = self.tmp / f"baixado{suffix}"
        path.write_bytes(self.s3.objects[key][0])
        return str(path)

    def upload_arquivo(self, path, key):
        self.s3.objects[key] = (Path(path).read_bytes(), {})
        return key


@pytest.fixture
def script(monkeypatch, tmp_path):
    fresh_import(monkeypatch, "conversao.processamento", "conversao", LAKE_TMPDIR=str(tmp_path))
    return fresh_import(monkeypatch, "scripts.estaticos_para_staging", "plugins", "scripts")


NOVA = ds("snh/staging/portarias/nova/*.parquet", pattern=r"nova\.csv", columns=("a", "b"))


def test_ensaio_depois_carga_e_a_seguinte_nao_converte_de_novo(script, tmp_path):
    s3 = FakeS3()
    key = chave("portarias", "nova")
    s3.objects[key] = (b"A;B\n1;2\n", {})
    lake = LakeFake(s3, tmp_path)

    def rodar(aplicar):
        return script.executar(lake, s3, "b", [], [], aplicar, [NOVA], "r1")

    body, failed = rodar(False)
    assert not failed and "Cargas do raw a converter: 1" in body and "approved: 1" in body
    assert [k for k in s3.objects if k.startswith("snh/staging")] == [
        f"snh/staging_dryrun/portarias/nova/load_id={LOAD}/nova.parquet"
    ]
    assert not s3.list_keys("b", "snh/_controle/")  # o ensaio não marca nada como feito

    body, failed = rodar(True)
    assert not failed and "approved: 1" in body
    assert f"snh/staging/portarias/nova/load_id={LOAD}/nova.parquet" in s3.objects
    assert s3.list_keys("b", "snh/_controle/staging_log/")
    assert rodar(True) is None  # nada novo: a DAG pula, o script avisa e sai com 0


def test_uma_carga_com_erro_nao_para_as_outras_e_falha_o_resumo(script, monkeypatch):
    s3 = FakeS3()
    boa, ruim = chave("portarias", "nova"), chave("portarias", "ruim")
    s3.objects |= {boa: (b"", {}), ruim: (b"", {})}
    datasets = [NOVA, ds("snh/staging/portarias/ruim/*.parquet", pattern=r"ruim\.csv")]

    def converter(lake, hook, bucket, item, *args):
        if item["key"] == ruim:
            raise ConnectionError("caiu a VPN")
        return [{"raw_key": item["key"], "status": "converted", "structural": "approved"}]

    monkeypatch.setattr(script.estaticos, "converter", converter)
    body, failed = script.executar(None, s3, "b", [], [], True, datasets, "r1")
    assert failed and "approved: 1" in body
    assert f"{ruim} ConnectionError: caiu a VPN" in body


def test_listar_le_o_controle_uma_vez_e_leva_as_linhas_anteriores_no_item(monkeypatch):
    """Relido em cada `transform`, o controle virava uma rajada de GETs (429 no mcid)."""
    from plugins.datalake import tasks

    s3 = FakeS3()
    velha, nova = chave("portarias", "nova", "20261101T000000Z"), chave("portarias", "nova")
    s3.objects |= {velha: (b"", {}), nova: (b"", {})}
    base = {f: None for f in tasks.STAGING_FIELDS} | {"execution_id": "r0", "column_map": {}}
    tasks.record(s3, "b", [base | {"raw_key": velha, "status": "converted", "n_linhas": 7}])
    leituras = []
    ler = estaticos.read_rows
    monkeypatch.setattr(estaticos, "read_rows", lambda *a: leituras.append(a) or ler(*a))

    listed, itens = estaticos.listar(s3, "b", [], [], [NOVA])
    assert listed == {"keys": [nova], "errors": []} and len(leituras) == 1
    assert itens == [{"key": nova, "previous_rows": 7}]


def test_hook_do_script_pagina_a_listagem_e_grava_bytes(script):
    class Cliente:
        put = {}

        def get_paginator(self, nome):
            assert nome == "list_objects_v2"
            paginas = [{"Contents": [{"Key": "a"}]}, {}, {"Contents": [{"Key": "b"}]}]
            return type("P", (), {"paginate": lambda self, Bucket, Prefix: paginas})()

        def put_object(self, Bucket, Key, Body):
            self.put[Key] = Body

    hook = script.Hook(Cliente())
    assert hook.list_keys("b", "p/") == ["a", "b"]
    hook.load_bytes(b"x", "k", "b", replace=True)
    assert Cliente.put == {"k": b"x"}


def test_relatorio_sem_nada_novo_e_none_e_task_perdida_falha():
    assert estaticos.relatorio({"keys": [], "errors": []}, []) is None
    _, failed, _ = estaticos.relatorio({"keys": ["k1", "k2"], "errors": []}, [[]])
    assert failed  # k2 ficou sem resultado (a task do Airflow falhou)
    body, failed, _ = estaticos.relatorio({"keys": [], "errors": ["grupo x: erro"]}, [])
    assert failed and "grupo x: erro" in body

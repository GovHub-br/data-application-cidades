"""Dados estáticos postos à mão no raw e a `dados_estaticos_dag` que os converte."""

import re

import pytest

from plugins.datalake import contract, estaticos

LOAD = "20261211T120000Z"


def ds(path, dag=estaticos.DAG_ID, pattern=r".+\.csv"):
    return contract.Dataset(
        source="s", name="x", path=path, file_pattern=re.compile(pattern), dag=dag
    )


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

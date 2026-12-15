"""ODCS contracts of the sources (ADR-0006) and the dbt sources generated from them."""

from pathlib import Path

import pytest
import yaml

from contratos import gerar_sources
from plugins.datalake import contract

CONTRACTS = sorted(gerar_sources.CONTRACTS.rglob("*.odcs.yaml"))


def test_generated_sources_are_up_to_date():
    stale = [
        str(path.relative_to(gerar_sources.ROOT))
        for path, content in gerar_sources.generate().items()
        if not path.exists() or path.read_text(encoding="utf-8") != content
    ]
    assert not stale, "Run `uv run python scripts/contratos/gerar_sources.py`: " + ", ".join(stale)


def test_no_generated_source_without_contract():
    generated = {p.name for p in gerar_sources.TARGET.glob("*.yml")}
    assert generated == {f"{yaml.safe_load(c.read_text())['id']}.yml" for c in CONTRACTS}


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: Path(p).name)
def test_each_dataset_is_matched_by_one_object(path):
    """A new raw file must match one object: two objects with the same pattern would
    split the same delivery (ADR-0006: one object per dataset)."""
    contract = yaml.safe_load(path.read_text())
    keys = [
        (gerar_sources.custom(o)["file_pattern"], gerar_sources.custom(o)["path"])
        for o in contract["schema"]
    ]
    assert len(keys) == len(set(keys))
    for obj in contract["schema"]:
        props = gerar_sources.custom(obj)
        assert props["path"].startswith("snh/staging/") and props["file_pattern"]
        assert props["load_type"] in ("full", "incremental")


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: Path(p).name)
def test_contract_is_valid_odcs(path):
    """Lint against the ODCS JSON Schema (datacontract-cli, dev group)."""
    from datacontract.data_contract import DataContract

    result = DataContract(data_contract_file=str(path)).lint()
    assert result.result == "passed", [c.reason for c in result.checks if c.result != "passed"]


_G = "snh/raw/sftp/fabrica/GEFUS/"
_GEAVO = "snh/raw/sftp/caixa.geavo/GEAVO/"
# tabela do dbt lida do SFTP -> arquivo de exemplo, como chega na raw (sem `load_id=`)
SFTP_EXEMPLOS = {
    "gefus_fundo_social": _G + "PMCMV_FAIXA3_MCID_2026_01_31.csv",
    "reforma_contratos": _G + "PMCMV_REFORMAS_MCID_2026_01_31.csv",
    "far_contratos_pf_novo": _G + "MONT_CONT_PF_FAR_20260131.csv",
    "far_contratos_pf_caixa": _G
    + "INT039_MinisterioCidades_FAR_CAIXA_PF_20260131_CONTINGENCIA.TXT",
    "far_contratos_pf_bb": _G + "INT021_MinisterioCidades_FAR_BB_PF_20260131_CONTINGENCIA.TXT",
    "far_empreendimentos_caixa_int040": _G
    + "INT040_MinisterioCidades_FAR_CAIXA_EMPREENDIMENTOS_20260131.TXT",
    "fds_empreendimentos_caixa_int059": _G
    + "INT059_MinisterioCidades_FDS_CAIXA_EMPREENDIMENTOS_20260131.TXT",
    "sftp_int042_fds_caixa_familias": _G + "INT042_MinisterioCidades_FDS_CAIXA_PF_20260131.TXT",
    "sftp_int059_fds_caixa_empreendimentos": _G
    + "INT059_MinisterioCidades_FDS_CAIXA_EMPREENDIMENTOS_20260131.TXT",
    "sftp_int055_liberacoes_caixa_bb": _G
    + "INT055_MinisterioCidades_LIBERACOES_CAIXA_BB_20260131.TXT",
    "sftp_int057_pnhr_bb_empreendimentos": _G
    + "INT057_MinisterioCidades_PNHR_BB_EMPREENDIMENTOS_20260131.TXT",
    "sftp_int058_pnhr_bb_familias": _G + "INT058_MinisterioCidades_PNHR_BB_PF_20260131.TXT",
    "sftp_int064_pnhr_caixa_familias": _G + "INT064_MinisterioCidades_PNHR_CAIXA_PF_20260131.TXT",
    "sftp_int065_pnhr_caixa_empreendimentos": _G
    + "INT065_MinisterioCidades_PNHR_CAIXA_EMPREENDIMENTOS_20260131.TXT",
    "sftp_gehis_andamento_obra": _G + "CAIXA_AF_GEHIS_ANDAMENTO_OBRA_M20260131.TXT",
    "sftp_portaria_162_2018_rural": _G + "FDS/Anexo_Portaria MCidades nº 162, de 27_02_2018.xlsx",
    "sftp_snh_pmcmv_dados_prioritarios_af_caixa": _G
    + "202601_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv",
    "sftp_snh_pmcmv_dados_prioritarios_af_caixa_serie": _G
    + "202601_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA.csv",
    "sftp_snh_pmcmv_dados_prioritarios_af_caixa_entregas": _G
    + "202601_SNH_PMCMV_DADOS_PRIORITARIOS_AF_CAIXA_ENTREGAS.csv",
    "sftp_snh_pmcmv_dados_prioritarios_af_bb": _G + "202601_SNH_PMCMV_DADOS_PRIORITARIOS_AF_BB.txt",
    "cadunico_familia_beneficiario": _G + "CadUnico/ARQ_FAMILIA_PBF_09012026_SB8.TXT",
    "cadunico_pessoa": _G + "CadUnico/ARQ_PESSOA_PBF_12122025_SB8.TXT",
    "geavo_cci_analitico": _GEAVO + "MC20260131.zip/MCidades_CCI_CCA_2026.mdb/CCI_Analitico.csv",
    "geavo_cca_analitico": _GEAVO + "MC20260131.zip/MCidades_CCI_CCA_2026.mdb/CCA_Analitico.csv",
    "geavo_fgts_pf": _GEAVO + "Base_PF_FGTS_20260131.zip/Base_PF_FGTS_20260131.txt",
    "geavo_fgts_pj": _GEAVO + "Base_PJ_FGTS_20260131.zip/Base_PJ_FGTS_20260131.txt",
}


def _tabelas_sftp_do_dbt() -> set:
    """Tabelas das fontes escritas à mão que leem o SFTP (as de `fontes/` são geradas dos contratos)."""
    models = gerar_sources.ROOT / "dbt" / "mcid" / "models"
    return {
        t["name"]
        for f in models.rglob("*.yml")
        if f.parent.name != "fontes"
        for s in (yaml.safe_load(f.read_text(encoding="utf-8")) or {}).get("sources", [])
        for t in s.get("tables", [])
        if t["name"].startswith("sftp_") or "/sftp/" in (t.get("meta") or {}).get("caminho", "")
    }


def test_sftp_examples_cover_every_dbt_source():
    assert _tabelas_sftp_do_dbt() == set(SFTP_EXEMPLOS)


@pytest.mark.parametrize("tabela", sorted(SFTP_EXEMPLOS))
def test_each_sftp_dbt_source_has_a_contract(tabela):
    """Arquivo do SFTP sem contrato fica `uncataloged` na raw e não chega ao dbt."""
    assert contract.match(SFTP_EXEMPLOS[tabela], contract.load())


@pytest.mark.parametrize(
    "key",
    [
        _G + "CAIXA_AF_GEHIS_ANDAMENTO_OBRA_M202107.TXT",  # retrato mensal de 6 dígitos
        _G + "ANTERIORES/CAIXA_AF_GEHIS_ANDAMENTO_OBRA_M20250131.TXT",
    ],
)
def test_gehis_history_is_matched(key):
    """A bronze do GEHIS lê a série toda, inclusive o que está em ANTERIORES/."""
    assert contract.match(key, contract.load())


@pytest.mark.parametrize(
    "key",
    [
        _G + "ANTERIORES/INT055_MinisterioCidades_LIBERACOES_CAIXA_BB_20250318.TXT",
        _G + "ANTERIORES/INT057_MinisterioCidades_PNHR_BB_EMPREENDIMENTOS_20241129.TXT",
        _G + "ANTERIORES/INT058_MinisterioCidades_PNHR_BB_PF_20241129.TXT",
        _G + "ANTERIORES/INT064_MinisterioCidades_PNHR_CAIXA_PF_20241129.TXT",
        _G + "ANTERIORES/INT065_MinisterioCidades_PNHR_CAIXA_EMPREENDIMENTOS_20241129.TXT",
    ],
)
def test_rural_int_history_is_not_matched(key):
    """Essas bronzes leem só a remessa mais recente: o histórico de ANTERIORES/ fica na raw."""
    assert contract.match(key, contract.load()) is None


def test_datasets_read_whole_by_the_dbt_carry_the_historico_mark():
    """Os contratos cuja bronze lê a série inteira (ou um corte fixo) convertem todo arquivo."""
    marcados = {d.name for d in contract.load() if d.historico}
    assert marcados == {
        "andamento_obra_caixa",
        "rural_portaria_162_2018",
        "dados_prioritarios_af_caixa",
        "far_empreendimentos_caixa",
        "fds_empreendimentos_caixa",
        "cadunico_familia",
        "cadunico_pessoa",
    }

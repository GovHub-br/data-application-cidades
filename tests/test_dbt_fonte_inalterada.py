"""Models que só são recriados com fonte nova (dbt/mcid/macros/fonte_inalterada.sql)."""

from tests.test_cosmos_grupos import _dbt_ls

CADUNICO = {
    "bronze_sftp_arq_pessoa_pbf",
    "bronze_sftp_arq_familia_pbf",
    "prata_reforma_casa_brasil_pessoa",
    "prata_reforma_casa_brasil_familia",
}


def _tem_hash(no: dict) -> bool:
    return bool((no.get("meta") or {}).get("coluna_hash_fonte"))


def test_tabelas_do_cadunico_e_seus_pais(tmp_path) -> None:
    nos = {no["unique_id"]: no for no in _dbt_ls(tmp_path)}
    com_hash = [no for no in nos.values() if _tem_hash(no)]
    assert {no["name"] for no in com_hash} >= CADUNICO

    # com um pai que a macro não compara (model sem o hash, seed, fonte do banco), o model
    # seria recriado em toda execução
    sem_hash = [
        f"{no['name']} <- {pai}"
        for no in com_hash
        for pai in no["depends_on"]["nodes"]
        if not (
            _tem_hash(nos[pai])
            if pai.startswith("model.")
            else pai.startswith("source.") and (nos[pai].get("meta") or {}).get("caminho")
        )
    ]
    assert not sem_hash, "pais que a macro não compara:\n" + "\n".join(sem_hash)

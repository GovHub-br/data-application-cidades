"""Todo model que lê fonte direto tem as colunas em macros/fonte_ausente/colunas_da_fonte.sql.

Sem elas, a fonte ausente num ambiente novo volta a derrubar a mcid_cosmos_dag.
"""

import re
from pathlib import Path

DBT = Path(__file__).resolve().parents[1] / "dbt" / "mcid"
LE_FONTE = re.compile(
    r"s3://|\b(?:source|fonte_lake|caminho_fonte_lake|bronze_dhist)\(", re.IGNORECASE
)


def _sem_comentarios(sql: str) -> str:
    return re.sub(r"\{#.*?#\}|--[^\n]*", "", sql, flags=re.DOTALL)


def test_models_que_leem_fonte_tem_colunas() -> None:
    codigo = {p.stem: _sem_comentarios(p.read_text()) for p in (DBT / "models").rglob("*.sql")}
    efemeros = {nome for nome, sql in codigo.items() if "ephemeral" in sql and LE_FONTE.search(sql)}
    leem = {
        nome
        for nome, sql in codigo.items()
        if LE_FONTE.search(sql) or any(re.search(rf"ref\(.{e}.\)", sql) for e in efemeros)
    } - efemeros
    assert len(leem) > 150, "o padrão que acha quem lê fonte deixou de funcionar"

    lista = (DBT / "macros" / "fonte_ausente" / "colunas_da_fonte.sql").read_text()
    declarados = set(re.findall(r'^\s+"([^"]+)": "', lista, re.MULTILINE))
    assert leem <= declarados, f"faltam em colunas_da_fonte(): {sorted(leem - declarados)}"
    assert declarados <= leem, f"sobram em colunas_da_fonte(): {sorted(declarados - leem)}"

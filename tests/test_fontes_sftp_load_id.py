"""Fonte do SFTP no dbt acha o arquivo em qualquer carga (`load_id=`), em qualquer ambiente.

Caminho sem a pasta da carga, ou com o `load_id` do lab, deixa a bronze sem fonte no MCid.
"""

import re
from pathlib import Path

import duckdb
import pytest
import yaml

MODELS = Path(__file__).resolve().parents[1] / "dbt" / "mcid" / "models"


def test_caminho_do_sftp_cobre_qualquer_carga() -> None:
    # models/fontes/ é gerado dos contratos e nenhum model lê esses caminhos
    arquivos = [p for p in MODELS.rglob("*.yml") if p.parent.name != "fontes"]
    caminhos = [
        tabela.get("meta", {}).get("caminho", "")
        for arquivo in arquivos
        for fonte in (yaml.safe_load(arquivo.read_text(encoding="utf-8")) or {}).get("sources", [])
        for tabela in fonte.get("tables", [])
    ]
    sftp = [c for c in caminhos if c.startswith("snh/staging/sftp/")]
    assert sftp, "nenhuma fonte do SFTP encontrada"
    assert not [c for c in sftp if "/**/" not in c and "/load_id=*/" not in c]


def _ordem(macro: str, coluna: str) -> str:
    """O `order by` da macro, como o banco o recebe."""
    sql = (MODELS.parent / "macros" / f"{macro}.sql").read_text(encoding="utf-8")
    ordem = re.search(r"order by\s(.*?)\slimit 1", sql, re.S).group(1)
    return re.sub(r'"\s*~ "', "", ordem).replace(coluna, "f")


@pytest.mark.parametrize(
    ("macro", "coluna", "vigente", "outros"),
    [
        # carga nova com entrega antiga não vence
        (
            "fonte_lake",
            "file",
            "G/load_id=20261126T0Z/MC20261127.zip/a.mdb/CCI.parquet",
            ["G/load_id=20261207T0Z/MC20261113.zip/a.mdb/CCI.parquet"],
        ),
        # legado solto, ANTERIORES e carga nova na mesma série; a reenviada desempata pela carga
        (
            "fonte_lake",
            "file",
            "G/load_id=20261208T0Z/F3_2026_12_04.parquet",
            [
                "G/F3_2026_12_04.parquet",
                "G/load_id=20261207T0Z/F3_2026_12_04.parquet",
                "G/ANTERIORES/F3_2026_11_20.parquet",
            ],
        ),
        # `2026_01` e `202610` na mesma série
        ("arquivo_mais_recente", "arquivo", "G/202610_SNH.parquet", ["G/2026_01_SNH.parquet"]),
        (
            "arquivo_mais_recente",
            "arquivo",
            "G/load_id=20261208T0Z/R_2026_12_04.parquet",
            ["G/R_2026_12_04.parquet", "G/load_id=20261209T0Z/R_2026_11_27.parquet"],
        ),
    ],
)
def test_vence_a_referencia_e_a_carga_desempata(macro, coluna, vigente, outros) -> None:
    achado = duckdb.execute(
        f"select f from (select unnest(?) as f) order by {_ordem(macro, coluna)} limit 1",
        [[*outros, vigente]],
    ).fetchone()
    assert achado == (vigente,)

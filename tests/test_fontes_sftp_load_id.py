"""Fonte do SFTP no dbt acha o arquivo em qualquer carga (`load_id=`), em qualquer ambiente.

Caminho sem a pasta da carga, ou com o `load_id` do lab, deixa a bronze sem fonte no MCid.
"""

from pathlib import Path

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

"""Exporta o inventario publico da Conjuntura."""

import json
import re
from collections import Counter

from tooling.common import SITE_DIR, read_json


def exportar_conjuntura():
    dbt = read_json("dbt")
    airflow = read_json("airflow")

    modelos = [
        m for m in dbt["modelos"]
        if m["projeto"] == "mcid"
        and m["dominio"] == "conjuntura"
    ]

    camadas = Counter(m["camada"] for m in modelos)

    paginas = {str(i): [] for i in range(1, 8)}
    qualidade = []
    indicadores = []
    consolidador = None

    for m in modelos:
        registro = {
            "nome": m["nome"],
            "descricao": m.get("descricao", ""),
            "testes": m.get("testes", 0),
            "camada": m["camada"],
        }

        match = re.match(
            r"ouro_conjuntura_boletim_p(\d+)_",
            m["nome"]
        )

        if match and match.group(1) in paginas:
            paginas[match.group(1)].append(registro)

        elif "qualidade/" in m["caminho"]:
            qualidade.append(registro)

        elif m["nome"] == "ouro_conjuntura_boletim_valores":
            consolidador = registro

        elif m["camada"] == "gold":
            indicadores.append(registro)

    payload = {
        "schema_version": 1,
        "coleta_dbt": dbt.get("gerado_em"),
        "coleta_airflow": airflow.get("gerado_em"),
        "total_modelos": len(modelos),
        "total_testes": sum(m["testes"] for m in modelos),
        "camadas": dict(camadas),
        "total_quadros": sum(len(x) for x in paginas.values()),
        "total_qualidade": len(qualidade),
        "paginas": paginas,
        "qualidade": qualidade,
        "indicadores": indicadores,
        "consolidador": consolidador,
    }

    destino = SITE_DIR / "data"
    destino.mkdir(parents=True, exist_ok=True)

    (destino / "conjuntura.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    print("Inventario da Conjuntura exportado.")
    return payload


if __name__ == "__main__":
    exportar_conjuntura()

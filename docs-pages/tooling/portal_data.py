"""Exporta indicadores do escopo MCID para o novo portal."""

import json
from datetime import datetime, timezone

from tooling import dados
from tooling.common import SITE_DIR, read_json


def exportar():
    git = read_json("git_pr")
    dbt = read_json("dbt")
    airflow = read_json("airflow")

    curadoria = dados.carregar_curadoria()
    escopo = curadoria["escopo"]

    modelos = dados.modelos_do_escopo(dbt, escopo)
    dags = dados.dags_do_escopo(airflow, escopo)

    dominios = dados.montar_dominios(
        curadoria,
        modelos,
        dags,
        git.get("entregas", [])
    )

    entregas = dados.entregas_do_escopo(git, dominios)

    metricas = dados.metricas(
        dominios,
        dags,
        entregas,
        escopo,
        git
    )

    linhas = dados.montar_linhas(curadoria, dominios)

    payload = {
        "schema_version": 1,
        "gerado_em": datetime.now(timezone.utc).isoformat(),
        "coletas": {
            "git": git.get("gerado_em"),
            "dbt": dbt.get("gerado_em"),
            "airflow": airflow.get("gerado_em")
        },
        "metricas": metricas,
        "camadas": dados.camadas_de(modelos),
        "dominios": [
            {
                "slug": d["slug"],
                "rotulo": d["rotulo"],
                "total": d["total"],
                "camadas": d["camadas"],
                "testes": d["testes"],
                "total_dags": len(d["dags"]),
                "total_entregas": len(d["entregas"]),
                "href": d["href"]
            }
            for d in dominios
        ],
        "linhas": [
            {
                "dominio": linha.get("dominio"),
                "rotulo": linha.get("nome"),
                "cobertura_declarada": linha["coberta"],
                "possui_modelos": linha["modelos"] > 0,
                "modelos": linha["modelos"],
                "href": linha["href"]
            }
            for linha in linhas
        ]
    }

    destino = SITE_DIR / "data"
    destino.mkdir(parents=True, exist_ok=True)

    arquivo = destino / "monitoramento.json"

    arquivo.write_text(
        json.dumps(
            payload,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    print(f"Monitoramento exportado: {arquivo}")
    return payload


if __name__ == "__main__":
    exportar()

"""Exporta o monitoramento tecnico do portal MCID."""

import json
from datetime import datetime, timezone

from tooling import dados
from tooling.common import SITE_DIR, read_json

ROTULOS = {
    "conjuntura": "Conjuntura",
    "dados_historicos": "Dados históricos",
    "far": "FAR",
    "fds": "Entidades - FDS",
    "fnhis": "FNHIS",
    "rural": "Rural",
    "linha_financiada": "Linha Financiada",
    "pro_moradia": "Pró-Moradia",
    "reforma_casa_brasil": "Reforma Casa Brasil",
    "trabalho_social": "Trabalho Social",
}

LINHAS = [
    ("FAR", "far"),
    ("Entidades - FDS", "fds"),
    ("Rural", "rural"),
    ("FNHIS Sub-50", "fnhis"),
    ("Carta de Crédito Pessoal", "linha_financiada"),
    ("Carta de Crédito Associativo", "linha_financiada"),
    ("Apoio à Produção", "linha_financiada"),
    ("MCMV Cidades", "linha_financiada"),
    ("Faixa 4 - Classe Média", "linha_financiada"),
    ("Pró-Moradia", "pro_moradia"),
    ("Reforma Casa Brasil", "reforma_casa_brasil"),
]


def exportar():
    dbt = read_json("dbt")
    airflow = read_json("airflow")
    git = read_json("git_pr")

    curadoria = dados.carregar_curadoria()
    escopo = curadoria["escopo"]

    modelos = dados.modelos_do_escopo(dbt, escopo)
    dags = dados.dags_do_escopo(airflow, escopo)

    curados = dados.montar_dominios(curadoria, modelos, dags, git.get("entregas", []))

    links = {d["slug"]: d["href"] for d in curados}
    dominios = []

    for slug in sorted({m["dominio"] for m in modelos}):
        registros = [m for m in modelos if m["dominio"] == slug]

        dominios.append(
            {
                "slug": slug,
                "rotulo": ROTULOS.get(slug, slug),
                "total": len(registros),
                "camadas": dados.camadas_de(registros),
                "testes": sum(m["testes"] for m in registros),
                "href": links.get(slug),
            }
        )

    dominios.sort(key=lambda d: -d["total"])
    por_slug = {d["slug"]: d for d in dominios}
    linhas = []

    for nome, slug in LINHAS:
        dominio = por_slug.get(slug, {})
        total = dominio.get("total", 0)

        status = "sem_evidencia"

        if total:
            status = (
                "dominio_compartilhado" if slug == "linha_financiada" else "dominio_identificado"
            )

        linhas.append(
            {
                "rotulo": nome,
                "dominio": slug,
                "modelos": total,
                "status": status,
            }
        )

    payload = {
        "schema_version": 2,
        "gerado_em": datetime.now(timezone.utc).isoformat(),
        "coletas": {
            "dbt": dbt.get("gerado_em"),
            "airflow": airflow.get("gerado_em"),
            "git": git.get("gerado_em"),
        },
        "metricas": {
            "total_modelos": len(modelos),
            "total_dominios": len(dominios),
            "total_testes": sum(m["testes"] for m in modelos),
            "total_dags": len(dags),
        },
        "camadas": dados.camadas_de(modelos),
        "dominios": dominios,
        "linhas": linhas,
    }

    destino = SITE_DIR / "data"
    destino.mkdir(parents=True, exist_ok=True)

    (destino / "monitoramento.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    return payload


if __name__ == "__main__":
    exportar()

"""Callback do Cosmos: model sem a fonte vira task `skipped`, e não falha."""

import json
from pathlib import Path
from typing import Any


def pular_fonte_ausente(project_dir: str, **_: Any) -> None:
    """Roda depois do dbt e antes de o Cosmos tratar o erro dele.

    O "FONTE AUSENTE" vem de dbt/mcid/macros/fonte_ausente.sql.
    """
    arquivo = Path(project_dir) / "target" / "run_results.json"
    if not arquivo.exists():  # o dbt parou antes de rodar qualquer nó
        return
    erros = [
        r["message"] or ""
        for r in json.loads(arquivo.read_text())["results"]
        if r["status"] in ("error", "fail")
    ]
    if erros and all("FONTE AUSENTE: " in erro for erro in erros):
        # Import aqui, não no topo: o dbt carrega como plugin todo módulo `dbt_*` do
        # PYTHONPATH, e `helpers/` está nele. No subprocesso do dbt dentro de uma task,
        # importar o Airflow no topo quebra com "Could not parse SQLAlchemy URL".
        from airflow.sdk.exceptions import AirflowSkipException

        raise AirflowSkipException("\n".join(erros))

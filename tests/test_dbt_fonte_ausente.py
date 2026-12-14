"""Só a fonte ausente vira skipped; qualquer outro erro do dbt continua falhando a task."""

import json
from pathlib import Path

import pytest
from airflow.sdk.exceptions import AirflowSkipException

from helpers.dbt_fonte_ausente import pular_fonte_ausente

AUSENTE = {"status": "error", "message": "Compilation Error\n  FONTE AUSENTE: s3://x/y.parquet"}
OUTRO = {"status": "error", "message": "HTTP 403 Forbidden"}
OK = {"status": "success", "message": "SELECT 1"}


def _resultado(pasta: Path, *results: dict) -> str:
    (pasta / "target").mkdir()
    (pasta / "target" / "run_results.json").write_text(json.dumps({"results": results}))
    return str(pasta)


def test_fonte_ausente_pula(tmp_path: Path) -> None:
    with pytest.raises(AirflowSkipException, match="y.parquet"):
        pular_fonte_ausente(_resultado(tmp_path, OK, AUSENTE), context={})


@pytest.mark.parametrize("results", [(OK,), (OUTRO,), (AUSENTE, OUTRO)])
def test_o_resto_segue_para_o_cosmos(tmp_path: Path, results: tuple) -> None:
    pular_fonte_ausente(_resultado(tmp_path, *results), context={})


def test_sem_run_results(tmp_path: Path) -> None:
    pular_fonte_ausente(str(tmp_path), context={})


def test_importar_nao_carrega_o_airflow() -> None:
    """O dbt carrega `helpers/dbt_*` como plugin no subprocesso da task, onde importar o
    Airflow quebra com "Could not parse SQLAlchemy URL". O import tem de ficar na função."""
    import subprocess
    import sys

    codigo = (
        "import sys; import helpers.dbt_fonte_ausente; "
        "sys.exit(any(m == 'airflow' or m.startswith('airflow.') for m in sys.modules))"
    )
    raiz = Path(__file__).resolve().parents[1]
    assert subprocess.run([sys.executable, "-c", codigo], cwd=raiz).returncode == 0

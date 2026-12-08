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

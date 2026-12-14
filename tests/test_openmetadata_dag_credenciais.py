"""Connection ausente vira erro que diz qual criar, não o "isn't defined" cru do Airflow."""

import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk.exceptions import AirflowFailException, AirflowNotFoundException  # noqa: E402

DAG = Path(__file__).resolve().parents[1] / "dags" / "snh" / "openmetadata_ingestion_dag.py"


@pytest.fixture
def dag_mod():
    spec = importlib.util.spec_from_file_location("openmetadata_ingestion_dag_teste", DAG)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def test_connection_ausente_diz_qual_criar(dag_mod, monkeypatch) -> None:
    def sem_connection():
        raise AirflowNotFoundException("The conn_id `airflow_metadata_db` isn't defined")

    grupo = dag_mod.CREDENCIAIS_BANCO_AIRFLOW
    monkeypatch.setitem(dag_mod._CREDENCIAIS, grupo, ("airflow_metadata_db", sem_connection))

    with pytest.raises(AirflowFailException, match="airflow_metadata_db.*não existe") as erro:
        dag_mod._exportar_credenciais(grupo)
    assert "OM_INGEST_" in str(erro.value)
    assert "bootstrap/README.md" in str(erro.value)

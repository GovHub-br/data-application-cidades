"""Limpeza do LAKE_TMPDIR: a DAG manual e o cleanup das vendas da MRV com o disco cheio."""

import importlib
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
from airflow.sdk.exceptions import AirflowFailException


@pytest.fixture
def limpar(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKE_TMPDIR", str(tmp_path / "lake_tmp"))
    (tmp_path / "lake_tmp" / "dag" / "run").mkdir(parents=True)
    (tmp_path / "lake_tmp" / "dag" / "run" / "a.csv").write_text("a")
    (tmp_path / "lake_tmp" / "solto.parquet").write_text("b")
    mod = importlib.import_module("dags.snh.maintenance.limpar_lake_tmp_dag")
    return mod.dag_instance.get_task("limpar_tudo").python_callable


def test_esvazia_o_volume_sem_seguir_link(limpar, tmp_path):
    fora = tmp_path / "fora"
    fora.mkdir()
    (fora / "fica.txt").write_text("c")
    (tmp_path / "lake_tmp" / "link").symlink_to(fora)
    limpar()
    assert list((tmp_path / "lake_tmp").iterdir()) == []
    assert (fora / "fica.txt").exists()


def test_lost_found_fica_e_nao_reprova(limpar, tmp_path):
    (tmp_path / "lake_tmp" / "lost+found").mkdir()
    limpar()
    assert [p.name for p in (tmp_path / "lake_tmp").iterdir()] == ["lost+found"]


def test_falha_numa_pasta_limpa_o_resto_e_reprova(limpar, tmp_path, monkeypatch):
    def rmtree(path, ignore_errors=False):
        if not ignore_errors:
            raise PermissionError(path)

    monkeypatch.setattr(shutil, "rmtree", rmtree)
    with pytest.raises(AirflowFailException, match="dag"):
        limpar()
    assert [p.name for p in (tmp_path / "lake_tmp").iterdir()] == ["dag"]


def test_cleanup_das_vendas_nao_cria_pasta(monkeypatch, tmp_path):
    mod = importlib.import_module("dags.snh.data_ingest.mrv.vendas_ingest_dag")
    ctx = {"run_id": "manual__1", "dag": SimpleNamespace(dag_id="vendas_ingest_dag")}
    monkeypatch.setenv("LAKE_TMPDIR", str(tmp_path))
    monkeypatch.setattr(mod, "get_current_context", lambda: ctx)
    cleanup = mod.dag_instance.get_task("cleanup").python_callable
    pasta = mod._run_dir()
    cleanup()
    assert not pasta.exists()

    def disco_cheio(*args, **kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "mkdir", disco_cheio)
    cleanup()

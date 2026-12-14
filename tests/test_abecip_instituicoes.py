"""abecip_instituicoes_ingest_dag: as competências do raw numa staging só, pelo mesmo
escritor das outras ingestões (texto + linhagem, B12)."""

import importlib
import io
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

RAW = "snh/raw/abecip/{}/financiamentos_por_instituicao.json"
STAGING = (
    "snh/staging/abecip/financiamentos_por_instituicao/"
    "load_id={}/financiamentos_por_instituicao.parquet"
)
ROW = {
    "periodo_rotulo": "2026-09",
    "instituicao_financeira": "CAIXA",
    "volume_mensal_milhoes": 10.5,
}


class FakeS3:
    def __init__(self, objects):
        self.objects, self.metadata = objects, {}

    def list_keys(self, bucket, prefix=""):
        return [k for k in self.objects if k.startswith(prefix)]

    def read_key(self, key, bucket):
        return self.objects[key].decode("utf-8")

    def get_conn(self):
        return self

    def head_object(self, Bucket, Key):
        return {"Metadata": self.metadata.get(Key, {})}

    def upload_file(self, filename, bucket, key, ExtraArgs):
        with open(filename, "rb") as f:
            self.objects[key] = f.read()
        self.metadata[key] = ExtraArgs["Metadata"]

    def cargas(self):
        return sorted(k for k in self.objects if k.startswith("snh/staging/"))


@pytest.fixture
def consolidar(monkeypatch, tmp_path):
    mod = importlib.import_module("dags.snh.data_ingest.abecip.abecip_instituicoes_ingest_dag")
    s3 = FakeS3({
        RAW.format("2026-09"): json.dumps([ROW] * 10).encode(),
        RAW.format("2026-10"): json.dumps({"dados": [ROW] * 10}).encode(),
        "snh/raw/abecip/financiamentos_modalidade/load_id=X/financiamentos_modalidade.xlsx": b"x",
    })  # fmt: skip
    dag_run = SimpleNamespace(run_after=datetime(2026, 11, 24, 7, tzinfo=timezone.utc))
    monkeypatch.setenv("LAKE_TMPDIR", str(tmp_path))
    monkeypatch.setattr(mod, "S3Hook", lambda aws_conn_id: s3)
    monkeypatch.setattr(mod, "Variable", SimpleNamespace(get=lambda key: "bucket"))
    monkeypatch.setattr(mod, "get_current_context", lambda: {"dag_run": dag_run})
    task = mod.dag_instance.get_task("consolidar").python_callable
    return SimpleNamespace(run=task, s3=s3, dag_run=dag_run)


def test_every_competence_in_one_text_staging(consolidar):
    resumo = consolidar.run()
    assert resumo == {"competencias": 2, "de": "2026-09", "ate": "2026-10", "linhas": 20}
    table = pq.read_table(io.BytesIO(consolidar.s3.objects[STAGING.format("20261124T070000Z")]))
    assert all(str(f.type) == "string" for f in table.schema)
    df = table.to_pandas()
    assert (
        df["competencia_referencia"].tolist() == ["2026-09"] * 10 + ["2026-10"] * 10
    )  # a pasta manda
    assert set(df["volume_mensal_milhoes"]) == {"10.5"}
    assert set(df["_load_id"]) == {"20261124T070000Z"}


def test_new_load_only_when_the_raw_changes(consolidar):
    consolidar.run()
    consolidar.dag_run.run_after += timedelta(days=1)
    with pytest.raises(AirflowSkipException):
        consolidar.run()
    assert consolidar.s3.cargas() == [STAGING.format("20261124T070000Z")]

    # competência já publicada e revisada pela ABECIP
    revisada = [{**ROW, "volume_mensal_milhoes": 11}] * 10
    consolidar.s3.objects[RAW.format("2026-09")] = json.dumps(revisada).encode()
    consolidar.run()
    assert consolidar.s3.cargas()[-1] == STAGING.format("20261125T070000Z")


@pytest.mark.parametrize(
    "raw_de_outubro", [None, [ROW]], ids=["competencia_sumiu", "poucas_linhas"]
)
def test_broken_extraction_is_not_written(consolidar, raw_de_outubro):
    consolidar.run()
    consolidar.dag_run.run_after += timedelta(days=1)
    if raw_de_outubro is None:
        del consolidar.s3.objects[RAW.format("2026-10")]
    else:
        consolidar.s3.objects[RAW.format("2026-10")] = json.dumps(raw_de_outubro).encode()
    with pytest.raises(AirflowFailException):
        consolidar.run()
    assert consolidar.s3.cargas() == [STAGING.format("20261124T070000Z")]

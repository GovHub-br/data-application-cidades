import base64
import json
import logging
import os
import re
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, get_current_context, task, teardown
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake import contract, readers
from plugins.datalake.api import staging_key, staging_record, write_text_parquet
from plugins.datalake.keys import RAW_PREFIX, load_id, load_id_of, raw_key
from plugins.datalake.tasks import previous_rows, record, summary
from scripts.lake_utils import md5_file

FOLDER = "infomoney/acoes_imob"  # snh/raw/infomoney/acoes_imob/load_id=<id>/imob_b3.json
FILE_NAME = "imob_b3.json"
# estatísticas de índice da B3: um ano de fechamentos diários por chamada, consulta em base64
ENDPOINT = "indexStatisticsProxy/IndexCall/GetPortfolioDay/"
FIRST_YEAR = 2022  # a ouro compara com 12 meses antes; a série começa em dez/2022


def _run_dir() -> Path:
    """LAKE_TMPDIR/<dag_id>/<run_id>/: os arquivos da execução, entre uma task e outra.

    shortcut: só funciona porque todo ambiente usa LocalExecutor com o LAKE_TMPDIR
    compartilhado; com outro executor, o extract passa a gravar no bucket.
    """
    ctx = get_current_context()
    run = re.sub(r"[^A-Za-z0-9_.-]", "_", ctx["run_id"])
    path = Path(os.environ.get("LAKE_TMPDIR") or "/tmp") / ctx["dag"].dag_id / run
    path.mkdir(parents=True, exist_ok=True)
    return path


def _lake() -> tuple[S3Hook, str, str]:
    """(hook, bucket, prefixo): o `dry_run` grava tudo embaixo de dryrun/."""
    dry = bool(get_current_context()["params"]["dry_run"])
    return S3Hook(aws_conn_id="lake_mcid"), Variable.get("lake_bucket"), "dryrun/" if dry else ""


@dag(
    dag_id="infomoney_imob",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Milena Rocha", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={"dry_run": False},
    tags=["cidades", "infomoney", "imob", "cotações", "conjuntura", "data-lake", "ingest"],
)
def infomoney_imob_dag() -> None:  # noqa: C901 - as tasks da DAG ficam dentro dela
    """Fechamentos diários do IMOB pela própria B3 para o lake (ADR-0004).

    Cada carga traz a série inteira, de FIRST_YEAR até o ano corrente (carga completa). As
    cargas antigas, da Alpha Vantage, só tinham os ~100 últimos pregões e pulavam dias (não
    trouxeram 30/09/2026); a prata junta tudo e a carga mais nova vence em cada pregão.

    extract → upload_to_s3 → transform → verify_structural_data_drift → upload_staging
    → report, e cleanup no fim.

    Param `dry_run`: grava tudo embaixo de `dryrun/` e não escreve nas tabelas de controle.
    """

    @task(retries=2, retry_exponential_backoff=True, execution_timeout=timedelta(minutes=30))
    @fail_fast_on_missing_config
    def extract() -> str:
        """Um ano por chamada (Connection `b3`), as respostas como vieram, por ano."""
        hook = HttpHook(method="GET", http_conn_id="b3")
        last = get_current_context()["dag_run"].run_after.year
        years = {}
        for year in range(FIRST_YEAR, last + 1):
            query = json.dumps({"index": "IMOB", "language": "pt-br", "year": str(year)})
            response = hook.run(
                ENDPOINT + base64.b64encode(query.encode()).decode(),
                extra_options={"timeout": 120},
            )  # != 2xx falha
            years[str(year)] = response.json()
        if not years[str(last)].get("results"):
            raise AirflowFailException(
                f"a B3 não devolveu os pregões de {last}: {list(years[str(last)])}"
            )
        path = _run_dir() / FILE_NAME
        path.write_text(json.dumps(years, sort_keys=True), encoding="utf-8")  # md5 estável
        return str(path)

    @task(retries=2, retry_exponential_backoff=True)
    @fail_fast_on_missing_config
    def upload_to_s3(path: str) -> str:
        """O arquivo em raw/infomoney/acoes_imob/load_id=<id>/; se igual à última carga, nada pousa.

        O md5 vai no metadado do objeto, e a próxima execução compara com ele (ADR-0005).
        """
        hook, bucket, prefix = _lake()
        load = load_id(get_current_context()["dag_run"].run_after)  # o mesmo num retry
        name, md5 = Path(path).name, md5_file(path)
        client = hook.get_conn()
        previous_loads = sorted(
            {load_id_of(k) for k in hook.list_keys(bucket, f"{prefix}{RAW_PREFIX}{FOLDER}/") or []}
            - {load, None}
        )
        if previous_loads:
            previous_key = f"{prefix}{raw_key(FOLDER, name, previous_loads[-1])}"
            known = {k.rsplit("/", 1)[-1] for k in hook.list_keys(bucket, previous_key) or []}
            if (
                name in known
                and client.head_object(Bucket=bucket, Key=previous_key)["Metadata"].get("md5")
                == md5
            ):
                raise AirflowSkipException("a série do IMOB não mudou desde a última carga")
        key = raw_key(FOLDER, name, load)
        client.upload_file(path, bucket, prefix + key, ExtraArgs={"Metadata": {"md5": md5}})
        return key

    @task
    def transform(key: str) -> dict:
        """A raw em Parquet local (texto + linhagem), pelo leitor do contrato `infomoney_cotacoes` (contracts/snh/infomoney/)."""
        hook, bucket, prefix = _lake()
        run_id = get_current_context()["run_id"]
        dataset = contract.match(key, contract.load())
        if dataset is None:  # fica na raw e vai para o resumo (ADR-0006)
            return staging_record(run_id, key, status="uncataloged")
        work = _run_dir() / "transform"
        work.mkdir(exist_ok=True)
        src = hook.download_file(
            prefix + key, bucket, str(work), preserve_file_name=True,
            use_autogenerated_subdir=False,
        )  # fmt: skip
        source_hash = md5_file(src)
        dst = str(work / "staging.parquet")
        df = readers.parse(dataset.reader, src)
        stats = write_text_parquet(df, dst, Path(key).name, source_hash, load_id_of(key))
        return staging_record(run_id, key, staging_key=staging_key(key), status="converted",
                              source_hash=source_hash, local_path=dst, **stats)  # fmt: skip

    @task
    def verify_structural_data_drift(rec: dict) -> dict:
        """Colunas e volume contra o contrato; `quarantined` não entra na staging."""
        if rec["status"] != "converted":
            return rec
        datasets = contract.load()
        dataset = contract.match(rec["raw_key"], datasets)
        previous = previous_rows(PostgresHook(postgres_conn_id="postgres_default"))
        meta = pq.read_metadata(rec["local_path"])
        header = [c for c in meta.schema.names if not c.startswith("_")]  # linhagem fora
        status, details = contract.structural_status(
            header, dataset, meta.num_rows, previous(dataset, datasets)
        )
        rec["structural"] = status
        if status == "quarantined":
            rec.update(status="quarantined", error_message=json.dumps(details)[:500])
        elif status in ("additive_drift", "known_rename"):
            rec["error_message"] = json.dumps(details)[:500]
        return rec

    @task(retries=2, retry_exponential_backoff=True)
    @fail_fast_on_missing_config
    def upload_staging(rec: dict) -> dict:
        """O Parquet aprovado em staging/infomoney/acoes_imob/load_id=<id>/ e o lake._staging_log."""
        hook, bucket, prefix = _lake()
        if rec["status"] == "converted":
            hook.load_file(rec["local_path"], prefix + rec["staging_key"], bucket, replace=True)
        if not prefix:  # o dry run lê as tabelas de controle, mas não grava
            record(PostgresHook(postgres_conn_id="postgres_default"), [rec])
        return {k: rec.get(k) for k in ("raw_key", "status", "structural", "error_message")}

    @task(trigger_rule="none_failed")
    def report() -> None:
        """Resumo da execução; falha com erro ou quarentena, fica verde sem carga nova."""
        rec = get_current_context()["ti"].xcom_pull(task_ids="upload_staging")
        if not rec:  # upload_to_s3 pulou: a fonte não mudou
            logging.info("[infomoney_imob] sem carga nova: o IMOB não mudou")
            return
        body, failed, notable = summary({"keys": [rec["raw_key"]]}, [rec])
        (logging.error if failed else logging.warning if notable else logging.info)(
            "[infomoney_imob] report\n%s", body
        )
        if failed:
            raise AirflowFailException(
                "ingestão do IMOB com erro ou quarentena; veja o resumo no log"
            )

    @teardown  # roda sempre e não conta para o estado da execução
    def cleanup() -> None:
        shutil.rmtree(_run_dir(), ignore_errors=True)

    staged = upload_staging(verify_structural_data_drift(transform(upload_to_s3(extract()))))
    staged >> report() >> cleanup()


dag_instance = infomoney_imob_dag()

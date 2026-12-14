import hashlib
import logging
import os
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from botocore.config import Config
from botocore.exceptions import ClientError

from plugins.datalake import contract
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.keys import load_id, load_id_of
from plugins.datalake.sftp import Control, _one, fresh_tmpdir, pending, reusable
from plugins.datalake.tasks import Lake, previous_rows, record, summary
from plugins.datalake.tasks import transform as transform_key
from scripts.lake_utils import md5_file

# Um usuário do SFTP da CAIXA por Connection (a autenticação é do provider SFTP), cada um
# com as pastas que enxerga; a `list_files` lista um login por vez, nesta ordem.
# O terceiro campo é o `root` de um login preso (chroot) numa pasta: o GEAVO vê
# /home/caixa.geavo como `/`; o lake e o controle seguem com o caminho completo.
LOGINS = {
    # GEFUS inclui GEFUS/CadUnico; a antiga /home/fabrica/CadUnico não existe mais
    "fabrica": ("sftp_mcid", ("/home/fabrica/Analise_SNH", "/home/fabrica/GEFUS"), ""),
    "geavo": ("sftp_geavo", ("/home/caixa.geavo/GEAVO",), "/home/caixa.geavo"),
}
LAKE_CONN = "aws_default"
# O RustFS responde 429 (Too Many Requests) sem código de erro no corpo. Os modos
# standard/adaptive do boto só tentam de novo um 429 com código de throttling conhecido
# (SlowDown, Throttling...), então desistem na hora; o legacy tenta de novo por status HTTP
# (429, 500, 502, 503, 504), com espera exponencial.
LAKE_CLIENT = Config(retries={"mode": "legacy", "max_attempts": 10})
# Erros do lake que passam sozinhos: vale tentar a task de novo, não esperar o dia seguinte
TRANSIENT = {"429", "500", "503", "SlowDown", "Throttling", "InternalError", "RequestTimeout"}


def _lake(dry_run: bool):
    # a Config given to the hook replaces the config_kwargs of the connection Extra (the hook's
    # wins in AwsConnectionWrapper): merge, so addressing_style and the like are kept
    base = S3Hook(aws_conn_id=LAKE_CONN).conn_config.botocore_config
    return Lake(
        S3Hook(aws_conn_id=LAKE_CONN, config=base.merge(LAKE_CLIENT) if base else LAKE_CLIENT),
        Variable.get("lake_bucket"),
        "dryrun/" if dry_run else "",
    )


def _transient(error: Exception) -> bool:
    if isinstance(error, ClientError):
        response = error.response or {}
        code = str(response.get("Error", {}).get("Code", ""))
        status = str(response.get("ResponseMetadata", {}).get("HTTPStatusCode", ""))
        return code in TRANSIENT or status in TRANSIENT
    return isinstance(error, (TimeoutError, ConnectionError))


@dag(
    schedule="0 2 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Gustavo", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={"dry_run": False, "limit": 0, "files": [], "redownload": False},
    tags=["sftp", "mcid", "cidades", "data-lake", "ingest"],
)
def sftp_ingest_dag() -> None:  # noqa: C901 - as tasks da DAG ficam dentro dela
    """Ingestão do SFTP do MCid (ADR-0004): list_files -> ingest (um por arquivo) -> report.

    `list_files` abre uma sessão por login (`LOGINS`: sftp_mcid, depois sftp_geavo) e lista os
    arquivos novos das pastas daquele login. `ingest` leva cada arquivo sozinho pelo processo
    inteiro: baixa, mascara a PII, sobe para `snh/raw/sftp/<pasta>/load_id=<id>/` (o original
    nunca pousa) e converte para a staging pelo leitor do contrato ODCS, segurando em
    quarentena o que não bate com ele. Uma nova tentativa da task, ou um disparo com `files`
    de um arquivo já pousado com o mesmo mtime, reaproveita o que já está na raw em vez de
    baixar de novo (a conversão roda outra vez). `report` escreve o resumo no log da task e
    falha a execução se houve erro ou quarentena; sem nada novo (nenhum arquivo, erro ou
    aviso), ele pula, e o dia sem entrega aparece como `skipped` na grade. Dois arquivos com os
    mesmos bytes na mesma run pousam os dois (o duplicado só vale entre runs).

    Params: `dry_run` faz tudo embaixo de `dryrun/`; lê o controle (snh/_controle/) mas não grava
    e não reaproveita a raw; `limit` lista no máximo N arquivos por login (0 = sem limite);
    `files` (caminhos completos no SFTP, ex. "/home/fabrica/GEFUS/x.csv") força só esses, mesmo
    os já pousados; `redownload` baixa de novo mesmo com o arquivo já na raw.
    """

    @task(execution_timeout=timedelta(hours=1))
    def list_files() -> list:
        """One entry per file to ingest as the return value (what `ingest` maps over); the
        listing warnings go to the `result` XCom and the known hashes to the `known` XCom."""
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        forced = tuple(ctx["params"]["files"] or ())
        reuse = bool(forced) and not dry and not ctx["params"]["redownload"]
        result = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}
        # max_active_runs=1: no other run of this DAG uses the folder while it is emptied
        fresh_tmpdir(os.environ.get("LAKE_TMPDIR"), "sftp_ingest_dag")
        real = _lake(False)  # the control is read from the real lake even in the dry run
        # one Control for every login: its log is read from the lake once per run, not per login
        control = Control(real.hook, real.bucket, ctx["run_id"], write=not dry)
        entries = []

        for conn_id, folders, root in LOGINS.values():  # one login after the other
            files = tuple(f for f in forced if f.startswith(tuple(d + "/" for d in folders)))
            if forced and not files:  # the forced files are all of another login
                continue
            sftp = SFTPHook(ssh_conn_id=conn_id)
            try:  # a login that fails must not lose what the others listed
                with sftp.get_managed_conn():  # one SSH session per login
                    found, part = pending(
                        sftp,
                        control,
                        folders=folders,
                        files=files,
                        limit=int(ctx["params"]["limit"] or 0),
                        root=root,
                    )
            except Exception as error:  # noqa: BLE001 — `report` fails the run
                ti = ctx["ti"]
                # Nothing lands here, so a transient error is always worth another try
                if _transient(error) and ti.try_number <= getattr(ti, "max_tries", 0):
                    raise
                result["errors"].append(f"{conn_id}: {type(error).__name__}: {error}"[:500])
                continue
            for name, items in part.items():
                result[name] += items
            entries += [
                {
                    "conn_id": conn_id,
                    "root": root,
                    "path": path,
                    "size": size,
                    "mtime": mtime,
                    "landed_load": load_id_of(control.landed(path, mtime, size) or "")
                    if reuse
                    else None,
                }
                for path, size, mtime in found
            ]
        seen = tuple(d + "/" for _, folders, _ in LOGINS.values() for d in folders)
        result["errors"] += [
            f"{f}: fora das pastas monitoradas" for f in forced if not f.startswith(seen)
        ]
        logging.info("[sftp_ingest_dag] list_files: %s", {k: len(v) for k, v in result.items()})
        ctx["ti"].xcom_push(key="result", value=result)
        ctx["ti"].xcom_push(
            key="known",
            value={
                "hashes": [] if forced else sorted(control.hashes()),
                "rejected": [] if forced else sorted(control.rejected_hashes()),
            },
        )
        return entries

    # hours: the CadÚnico arrives with tens of GB; a hung SSH session must not hold the run
    @task(pool="lake_conversao", execution_timeout=timedelta(hours=6))
    @fail_fast_on_missing_config
    def ingest(entry: dict) -> dict:
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        path, load = entry["path"], load_id(ctx["dag_run"].run_after)  # same on a retry
        lake, real = _lake(dry), _lake(False)
        control = Control(real.hook, real.bucket, ctx["run_id"], write=not dry)
        out = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}

        keys = []
        if not dry and not ctx["params"]["redownload"]:  # a retry or a forced file already in raw
            landed = load if control.landed_in_run(path, entry["mtime"]) else entry["landed_load"]
            if landed:
                keys = reusable(
                    lambda p: real.hook.list_keys(real.bucket, real.prefix + p), path, landed
                )
        if keys:
            out["keys"] = keys
        else:
            known = ctx["ti"].xcom_pull(task_ids="list_files", key="known") or {}
            tmpdir = fresh_tmpdir(
                os.environ.get("LAKE_TMPDIR"),
                f"sftp_ingest_dag/{hashlib.md5(path.encode(), usedforsecurity=False).hexdigest()}",
            )
            sftp = SFTPHook(ssh_conn_id=entry["conn_id"])
            with sftp.get_managed_conn():
                _one(
                    sftp,
                    lake.upload_arquivo,
                    control,
                    load,
                    md5_file,
                    tmpdir,
                    (path, entry["size"], entry["mtime"]),
                    set(known.get("hashes", [])),
                    out,
                    entry["root"],
                    set(known.get("rejected", [])),
                )

        recs = []
        if out["keys"]:
            dataset, previous = contract.load(), previous_rows(lake.hook, lake.bucket)
        for key in out["keys"]:
            part = transform_key(lake, key, ctx["run_id"], not dry, dataset, previous)
            if not dry:  # per key: a pod killed at member k keeps the records of the earlier ones
                record(lake.hook, lake.bucket, part)
            recs += part
        out["records"] = [
            {k: r.get(k) for k in ("raw_key", "status", "structural", "error_message")}
            for r in recs
        ]
        return out

    @task(trigger_rule="all_done")
    def report(results: list) -> None:
        ctx = get_current_context()
        extracted = ctx["ti"].xcom_pull(task_ids="list_files", key="result") or {
            "keys": [],
            "errors": ["a task list_files falhou antes de terminar; veja o log dela"],
        }
        entries = ctx["ti"].xcom_pull(task_ids="list_files") or []
        results = [r for r in results or [] if r]
        lost = len(entries) - len(results)
        records = [rec for r in results for rec in r["records"]]
        for r in results:
            for name in ("keys", "errors", "duplicates", "rejected"):
                extracted[name] = [*extracted.get(name, []), *r[name]]
        if (
            not records and not lost and not any(extracted.values())
        ):  # skipped on the grid: no delivery today
            raise AirflowSkipException("nada novo no SFTP: nenhum arquivo, erro ou aviso")
        body, failed, notable = summary(extracted, records, lost)
        # no e-mail service yet: the task log is the alert (error/warning stand out in the UI)
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[sftp_ingest_dag] report\n%s", body)
        if failed:
            raise AirflowFailException(
                "ingestão do SFTP com erro ou quarentena; veja o resumo no log"
            )

    report(ingest.expand(entry=list_files()))


dag_instance = sftp_ingest_dag()

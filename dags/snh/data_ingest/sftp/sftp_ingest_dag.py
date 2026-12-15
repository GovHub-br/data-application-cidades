import hashlib
import logging
import os
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from botocore.config import Config
from botocore.exceptions import ClientError

from plugins.datalake import legacy
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.keys import load_id
from plugins.datalake.sftp import Control, _one, fresh_tmpdir, pending
from plugins.datalake.tasks import Lake, summary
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
# below Airflow's max_map_length (1024): the rest is listed again by the next run
MAX_FILES = 1000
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


def _as_list(pulled) -> list:
    """The dicts of an XCom pull of all the mapped tasks: one dict or a list, without None or {}."""
    return [r for r in ([pulled] if isinstance(pulled, dict) else pulled or []) if r]


def _in_raw(lake, key) -> bool:
    """Whether the key the control says was landed still exists in the lake."""
    return bool(key) and lake.hook.check_for_key(key, lake.bucket)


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
    """Ingestão do SFTP do MCid (ADR-0004): list_files -> extract_load (um por arquivo) ->
    list_conversions -> transform (um por arquivo) -> report, e o dbt.

    `list_files` abre uma sessão por login (`LOGINS`: sftp_mcid, depois sftp_geavo) e lista os
    arquivos novos das pastas daquele login, sem baixar nada. `extract_load` leva cada arquivo
    sozinho até a raw: baixa, mascara a PII, sobe para `snh/raw/sftp/<pasta>/load_id=<id>/` (o
    original nunca pousa) e grava o controle. A raw é a garantia de não baixar de novo: uma nova
    tentativa da task, ou um disparo com `files` de um arquivo já pousado com o mesmo mtime e
    tamanho (e ainda no lake), não baixa (o arquivo sai em "Já na raw"). Com erro e tentativa
    restante, só aquele arquivo é tentado de novo.

    `list_conversions` lista tudo o que está na raw do SFTP e ainda não tem linha final no
    staging_log, não só o desta run: o que ficou sem converter numa run é pego na seguinte.
    `transform` converte cada arquivo (mesma conversão do canal manual, em
    `plugins/datalake/legacy.py`): o contrato quando existe, a conversão genérica quando não, e o
    que diverge do contrato vai para a staging marcado `divergent`, só com aviso. De uma série
    que o dbt lê só no arquivo mais recente (contrato sem `historico`) só o mais recente é
    convertido; os pendentes mais antigos ganham a linha final `skipped_superseded` e saem da fila
    (`list_conversions`). O erro de um
    arquivo não segura o dbt: `anything_converted` dispara o `mcid_cosmos_dag` se algo foi
    convertido.

    `report` é folha: escreve o resumo (ingestão e conversão) no log e falha a execução, em
    vermelho na grade, se houve erro de ingestão ou de conversão, ou arquivo cuja task falhou sem
    resultado; sem nada novo, ele pula. Em dry run não há conversão nem dbt.

    Params: `dry_run` faz tudo embaixo de `dryrun/`; lê o controle (snh/_controle/) mas não grava,
    não reaproveita a raw, não converte e não dispara o dbt; `limit` lista no máximo N arquivos por login e
    converte no máximo N (0 = sem limite); `files` (caminhos completos no SFTP, ex. "/home/fabrica/GEFUS/x.csv") força
    só esses, mesmo os já pousados (sem baixar de novo o que já está na raw); um arquivo já ingerido
    com os mesmos bytes sai como duplicado; use `redownload` para pousar de novo. `redownload`
    baixa e mascara de novo mesmo com o arquivo já na raw e ignora os hashes já conhecidos.
    """

    @task(execution_timeout=timedelta(hours=1))
    def list_files() -> list:
        """One entry per file to ingest as the return value (what `extract_load` maps over); the
        listing warnings go to the `result` XCom and the known hashes to the `known` XCom."""
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        forced = tuple(ctx["params"]["files"] or ())
        redownload = bool(ctx["params"]["redownload"])
        check = bool(forced) and not dry and not redownload
        result = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}
        result["left"], result["moved"], result["members"] = [], [], []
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
                        redownload=redownload,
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
                    "landed": check and _in_raw(real, control.landed(path, mtime, size)),
                    # a forced file the control lists but the raw lost lands again: its own
                    # bytes are no duplicate (the same bytes under another path still are)
                    "ignore_hash": control.lost_hashes(path, lambda k: _in_raw(real, k))
                    if check
                    else [],
                }
                for path, size, mtime in found
            ]
        if len(entries) > MAX_FILES:
            result["left"].append(f"{len(entries) - MAX_FILES} arquivo(s) para a próxima execução")
            entries = entries[:MAX_FILES]
        seen = tuple(d + "/" for _, folders, _ in LOGINS.values() for d in folders)
        result["errors"] += [
            f"{f}: fora das pastas monitoradas" for f in forced if not f.startswith(seen)
        ]
        logging.info("[sftp_ingest_dag] list_files: %s", {k: len(v) for k, v in result.items()})
        ctx["ti"].xcom_push(key="result", value=result)
        ctx["ti"].xcom_push(
            key="known",
            value={
                # only `redownload` ignores them: a forced file with known bytes is a duplicate
                "hashes": [] if redownload else sorted(control.hashes()),
                "rejected": [] if redownload else sorted(control.rejected_hashes()),
                # masked hash -> raw key: the same content never lands twice (see `_one`)
                "landed": {} if redownload else control.landed_files(),
            },
        )
        return entries

    # hours: the CadÚnico arrives with tens of GB; a hung SSH session must not hold the run
    # um arquivo por vez: dois CadÚnicos juntos dobram o disco local
    @task(execution_timeout=timedelta(hours=6), max_active_tis_per_dagrun=1)
    @fail_fast_on_missing_config
    def extract_load(entry: dict) -> dict:
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        path, ti = entry["path"], ctx["ti"]
        real = _lake(False)  # the control is read from the real lake even in the dry run
        control = Control(real.hook, real.bucket, ctx["run_id"], write=not dry)
        out = {
            "keys": [],
            "errors": [],
            "duplicates": [],
            "rejected": [],
            "already": [],
            "members": [],
            "landed": {},
        }
        # the raw is the guarantee of no new download: a retry, or a forced file already landed
        if (
            not dry
            and not ctx["params"]["redownload"]
            and (entry["landed"] or control.landed_in_run(path, entry["mtime"]))
        ):
            out["already"].append(path)
            return out
        known = ti.xcom_pull(task_ids="list_files", key="known") or {}
        tmpdir = fresh_tmpdir(
            os.environ.get("LAKE_TMPDIR"),
            f"sftp_ingest_dag/{hashlib.md5(path.encode(), usedforsecurity=False).hexdigest()}",
        )
        # what the extract_load before this one landed, by XCom and not by the lake, whose reads
        # would grow with the run. A retry has no guaranteed order and a pod killed after the
        # mask loses its hash: the file may land twice, never get lost
        landed = (
            {}
            if ctx["params"]["redownload"]
            else {k: list(v) for k, v in known.get("landed", {}).items()}
        )
        for r in (
            [] if ctx["params"]["redownload"] else _as_list(ti.xcom_pull(task_ids="extract_load"))
        ):
            for lid, keys in (r.get("landed") or {}).items():
                landed.setdefault(lid, []).extend(keys)
        before = {k: list(v) for k, v in landed.items()}
        sftp = SFTPHook(ssh_conn_id=entry["conn_id"])
        with sftp.get_managed_conn():
            _one(
                sftp,
                _lake(dry).upload_arquivo,
                control,
                load_id(ctx["dag_run"].run_after),  # the same on a retry: same keys
                md5_file,
                tmpdir,
                (path, entry["size"], entry["mtime"]),
                set(known.get("hashes", [])) - set(entry.get("ignore_hash", [])),
                out,
                entry["root"],
                set(known.get("rejected", [])),
                landed,
                lambda key: _in_raw(real, key),
            )
        out["landed"] = {
            lid: new
            for lid, keys in landed.items()
            if (new := [k for k in keys if k not in before.get(lid, ())])
        }
        if out["errors"] and ti.try_number <= getattr(ti, "max_tries", 0):
            raise RuntimeError(out["errors"][0])  # only this file is tried again
        return out

    @task(trigger_rule="all_done")
    def list_conversions() -> list:
        """What is in the raw of the SFTP without a final row in the control, not only what this
        run landed: what was left unconverted by an earlier run is picked up here."""
        ctx = get_current_context()
        if ctx["params"]["dry_run"]:
            raise AirflowSkipException("dry run: a conversão lê a raw real")
        items, result, total = legacy.plan(
            _lake(False), True, limit=int(ctx["params"]["limit"] or 0)
        )
        logging.info(
            "[sftp_ingest_dag] list_conversions: %d no canal, %d a converter", total, len(items)
        )
        legacy.mark_superseded(_lake(False), result, ctx["run_id"])  # they leave the queue
        ctx["ti"].xcom_push(key="result", value=result)
        return items

    # same conversion as the manual channel (lake_transform_dag): see plugins/datalake/legacy.py
    @task(pool="lake_conversao")
    @fail_fast_on_missing_config
    def transform(item: dict) -> list:
        return legacy.convert(_lake(False), item, get_current_context()["run_id"], True)

    @task(trigger_rule="all_done")
    def report(results: list, converted: list) -> None:
        ctx = get_current_context()
        pull = ctx["ti"].xcom_pull
        entries = pull(task_ids="list_files")
        extracted = pull(task_ids="list_files", key="result") or {"keys": []}
        if entries is None:  # list_files failed: the summary still shows what the rest did
            entries = []
            extracted["errors"] = [
                *extracted.get("errors", []),
                "a task list_files falhou antes de terminar; veja o log dela",
            ]
        results = [r for r in results or [] if r]
        lost = len(entries) - len(results)
        for r in results:
            for name in ("keys", "errors", "duplicates", "rejected", "already", "members"):
                extracted[name] = [*extracted.get(name, []), *r.get(name, [])]
        dry = bool(ctx["params"]["dry_run"])
        plan = pull(task_ids="list_conversions", key="result")
        if plan is None and not dry:  # the listing of the conversion failed
            extracted["errors"] = [
                *extracted.get("errors", []),
                "a task list_conversions falhou antes de terminar; veja o log dela",
            ]
        plan = plan or {"keys": []}
        converted = [c for c in converted or [] if c is not None]
        records = [rec for recs in converted for rec in recs]
        if not (
            lost
            or any(extracted.values())
            or any(plan.get(k) for k in ("keys", "errors", "left", "superseded_final"))
        ):
            raise AirflowSkipException("nada novo no SFTP: nenhum arquivo, erro ou aviso")
        body, failed, notable = summary(extracted, [], lost)
        if plan["keys"] or plan.get("errors") or plan.get("superseded_final") or records:
            conv_body, conv_failed, conv_notable = legacy.report(
                plan, records, len(plan["keys"]) - len(converted)
            )
            body, failed, notable = (
                f"{body}\n\nConversão\n{conv_body}",
                failed or conv_failed,
                notable or conv_notable,
            )
        # no e-mail service yet: the task log is the alert (error/warning stand out in the UI)
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[sftp_ingest_dag] report\n%s", body)
        if failed:
            raise AirflowFailException(
                "ingestão ou conversão do SFTP com erro; veja o resumo no log"
            )

    # an error in a file does not hold the dbt: it runs if something was converted
    @task.short_circuit(trigger_rule="all_done")
    def anything_converted(converted: list) -> bool:
        return legacy.anything_converted(converted)

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt",
        trigger_dag_id="mcid_cosmos_dag",
        wait_for_completion=False,
        reset_dag_run=False,
    )

    # `report` is a leaf: only the leaves decide the state of the run, and it must fail it
    loaded = extract_load.expand(entry=list_files())
    items = list_conversions()
    loaded >> items
    converted = transform.expand(item=items)
    report(loaded, converted)
    anything_converted(converted) >> trigger_dbt


dag_instance = sftp_ingest_dag()

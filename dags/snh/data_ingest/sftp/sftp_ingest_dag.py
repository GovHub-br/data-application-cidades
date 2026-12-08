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
from plugins.datalake.keys import load_id
from plugins.datalake.sftp import Control, fresh_tmpdir
from plugins.datalake.sftp import extract as extract_sftp
from plugins.datalake.tasks import Lake, previous_rows, record, summary
from plugins.datalake.tasks import transform as transform_key
from plugins.datalake.watch import ResourceWatch, stage
from scripts.lake_utils import md5_file

# Um usuário do SFTP da CAIXA por Connection (a autenticação é do provider SFTP), cada um
# com as pastas que enxerga; a DAG extrai um login por vez, nesta ordem.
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
    params={"dry_run": False, "limit": 0, "files": []},
    tags=["sftp", "mcid", "cidades", "data-lake", "ingest"],
)
def sftp_ingest_dag() -> None:  # noqa: C901 - as tasks da DAG ficam dentro dela
    """Ingestão do SFTP do MCid (ADR-0004): extract -> transform (um por arquivo) -> report.

    `extract` abre uma sessão por login (`LOGINS`: sftp_mcid, depois sftp_geavo) e, em
    cada uma, baixa os arquivos novos das pastas daquele login, mascara a PII e só então sobe
    para `snh/raw/sftp/<pasta>/load_id=<id>/` (o original nunca pousa). `transform` converte cada
    arquivo para a staging pelo leitor do contrato ODCS e segura em quarentena o que não
    bate com ele. `report` escreve o resumo no log da task e falha a execução se
    houve erro ou quarentena; sem nada novo (nenhum arquivo, erro ou aviso), ele pula, e o
    dia sem entrega aparece como `skipped` na grade.

    Params: `dry_run` faz tudo embaixo de `dryrun/`; lê o controle (snh/_controle/) mas não grava;
    `limit` baixa no máximo N arquivos por login (0 = sem limite); `files` (caminhos completos no SFTP,
    ex. "/home/fabrica/GEFUS/x.csv") força só esses, mesmo os já pousados.
    """

    # hours: the CadÚnico arrives with tens of GB; a hung SSH session must not hold the run
    @task(execution_timeout=timedelta(hours=6))
    def extract() -> list:
        """Keys to convert as the return value (what `transform` maps over); the whole
        result goes to the `result` XCom, read by `report`."""
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        forced = tuple(ctx["params"]["files"] or ())
        result = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}
        # max_active_runs=1: no other run of this DAG uses the folder while it is emptied
        tmpdir = fresh_tmpdir(os.environ.get("LAKE_TMPDIR"), "sftp_ingest_dag")
        real = _lake(False)  # the control is read from the real lake even in the dry run
        # one Control for every login: its log is read from the lake once per run, not per login
        control = Control(real.hook, real.bucket, ctx["run_id"], write=not dry)

        # memória e disco no log a cada 30 s: se o pod morrer sem erro, as últimas linhas mostram
        # o que encostou no limite (o log da task sobrevive à morte do pod)
        disks = {"lake_tmp": tmpdir, "disco do pod (/)": "/"}
        with ResourceWatch(disks, every=30):
            for conn_id, folders, root in LOGINS.values():  # one login after the other
                files = tuple(f for f in forced if f.startswith(tuple(d + "/" for d in folders)))
                if forced and not files:  # the forced files are all of another login
                    continue
                stage(f"sessão, controle e listagem do {conn_id}")
                sftp = SFTPHook(ssh_conn_id=conn_id)
                try:  # a login that fails must not lose what the others landed
                    with sftp.get_managed_conn():  # one SSH session per login
                        part = extract_sftp(
                            sftp,
                            _lake(dry).upload_arquivo,
                            control,
                            load_id(ctx["dag_run"].run_after),  # the same on a retry: same keys
                            md5_file,
                            tmpdir=tmpdir,
                            limit=int(ctx["params"]["limit"] or 0),
                            folders=folders,
                            files=files,
                            root=root,
                        )
                except Exception as error:  # noqa: BLE001 — `report` fails the run
                    ti = ctx["ti"]
                    # Only the SSH session, the control read and the listing get here (`_one` raises
                    # nothing per file), so nothing of this login landed. With nothing landed by the
                    # earlier logins either, failing the task lets the Airflow retry it instead of
                    # leaving it for the next day; otherwise a retry would skip what landed and
                    # `transform` would never see it.
                    if (
                        _transient(error)
                        and not result["keys"]
                        and ti.try_number <= getattr(ti, "max_tries", 0)
                    ):
                        raise
                    result["errors"].append(f"{conn_id}: {type(error).__name__}: {error}"[:500])
                    continue
                for name, items in part.items():
                    result[name] += items
        seen = tuple(d + "/" for _, folders, _ in LOGINS.values() for d in folders)
        result["errors"] += [
            f"{f}: fora das pastas monitoradas" for f in forced if not f.startswith(seen)
        ]
        logging.info("[sftp_ingest_dag] extract: %s", {k: len(v) for k, v in result.items()})
        ctx["ti"].xcom_push(key="result", value=result)
        return result["keys"]

    @task(pool="lake_conversao")
    @fail_fast_on_missing_config
    def transform(key: str) -> list:
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        lake = _lake(dry)
        recs = transform_key(
            lake,
            key,
            ctx["run_id"],
            not dry,
            contract.load(),
            previous_rows(lake.hook, lake.bucket),
        )
        if not dry:
            record(lake.hook, lake.bucket, recs)
        return [
            {k: r.get(k) for k in ("raw_key", "status", "structural", "error_message")}
            for r in recs
        ]

    @task(trigger_rule="all_done")
    def report(transformed: list) -> None:
        ctx = get_current_context()
        extracted = ctx["ti"].xcom_pull(task_ids="extract", key="result") or {
            "keys": [],
            "errors": ["a task extract falhou antes de terminar; veja o log dela"],
        }
        transformed = list(transformed or [])
        records = [rec for recs in transformed for rec in recs]
        if not records and not any(extracted.values()):  # skipped on the grid: no delivery today
            raise AirflowSkipException("nada novo no SFTP: nenhum arquivo, erro ou aviso")
        body, failed, notable = summary(
            extracted, records, len(extracted["keys"]) - len(transformed)
        )
        # no e-mail service yet: the task log is the alert (error/warning stand out in the UI)
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[sftp_ingest_dag] report\n%s", body)
        if failed:
            raise AirflowFailException(
                "ingestão do SFTP com erro ou quarentena; veja o resumo no log"
            )

    report(transform.expand(key=extract()))


dag_instance = sftp_ingest_dag()

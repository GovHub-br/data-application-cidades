import logging
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from botocore.config import Config

from plugins.datalake import contract, estaticos
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.keys import RAW_PREFIX
from plugins.datalake.tasks import CONTROL_PREFIX, Lake, previous_rows, read_rows, record, summary
from plugins.datalake.tasks import transform as transform_key

LAKE_CONN = "aws_default"
# O mesmo cliente da sftp_ingest_dag: o RustFS responde 429 sem código de throttling, e só o
# modo legacy do boto tenta de novo por status HTTP
LAKE_CLIENT = Config(retries={"mode": "legacy", "max_attempts": 10})


def _lake() -> Lake:
    """Sem prefixo `dryrun/` nem no ensaio: o arquivo foi posto no raw de verdade. No ensaio,
    o `transform` com apply=False grava a staging em snh/staging_dryrun/."""
    base = S3Hook(aws_conn_id=LAKE_CONN).conn_config.botocore_config
    return Lake(
        S3Hook(aws_conn_id=LAKE_CONN, config=base.merge(LAKE_CLIENT) if base else LAKE_CLIENT),
        Variable.get("lake_bucket"),
    )


@dag(
    dag_id=estaticos.DAG_ID,
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Will", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={"grupos": [], "chaves": [], "dry_run": False},
    tags=["mcid", "cidades", "data-lake", "transform", "estaticos"],
)
def dados_estaticos_dag() -> None:
    """Converte para a staging os dados estáticos postos à mão no raw: listar -> transform -> report.

    Dado estático não tem DAG de fonte. Quem entrega sobe o arquivo em
    `snh/raw/<grupo>/<tabela>/load_id=<UTC>/` (uma pasta por entrega), e esta DAG o converte
    com o contrato ODCS, como as outras: o que diverge do contrato vai para a staging marcado
    `divergent`, com aviso no report. Só pega o arquivo cujo contrato tem
    `dag: dados_estaticos_dag`; os grupos são as pastas desses contratos
    (`plugins/datalake/estaticos.py`). O que não tem contrato fica no raw. Só disparo manual.

    Params: `grupos` (ex. ["conjuntura_manual"]) limita a esses grupos, vazio = todos;
    `chaves` (chaves completas do raw) converte só essas, mesmo as já convertidas;
    `dry_run` lê o raw de verdade, grava a staging em snh/staging_dryrun/ e não grava o
    controle.
    """

    @task
    @fail_fast_on_missing_config
    def listar() -> list:
        """Chaves a converter como retorno (o que o `transform` expande); o resultado inteiro
        vai para o XCom `result`, que o `report` lê."""
        ctx = get_current_context()
        params = ctx["params"]
        lake = _lake()
        datasets = contract.load()
        try:
            escolhidos = estaticos.escolher(params["grupos"], datasets)
        except ValueError as error:  # parâmetro errado: tentar de novo não resolve
            raise AirflowFailException(str(error)) from error
        chaves = [
            chave
            for grupo in escolhidos
            for chave in lake.hook.list_keys(lake.bucket, f"{RAW_PREFIX}{grupo}/") or []
        ]
        # o controle é o mesmo das outras DAGs (snh/_controle/staging_log/), lido sempre do
        # lake de verdade: o ensaio não grava nele, então não marca nada como feito
        feitas = estaticos.finalizadas(read_rows(lake.hook, lake.bucket, CONTROL_PREFIX))
        keys, errors, de_fora = estaticos.pendentes(
            chaves, escolhidos, feitas, datasets, params["chaves"]
        )
        result = {"keys": keys, "errors": errors}
        logging.info(
            "[%s] grupos %s: %d chave(s) no raw, %d sem contrato desta DAG, %d a converter",
            estaticos.DAG_ID,
            escolhidos,
            len(chaves),
            de_fora,
            len(keys),
        )
        ctx["ti"].xcom_push(key="result", value=result)
        return keys

    @task(pool="lake_conversao")
    @fail_fast_on_missing_config
    def transform(key: str) -> list:
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        lake = _lake()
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
        listed = ctx["ti"].xcom_pull(task_ids="listar", key="result") or {
            "keys": [],
            "errors": ["a task listar falhou antes de terminar; veja o log dela"],
        }
        transformed = list(transformed or [])
        records = [rec for recs in transformed for rec in recs]
        if not records and not any(listed.values()):
            raise AirflowSkipException("nada novo no raw dos grupos escolhidos")
        body, failed, notable = summary(listed, records, len(listed["keys"]) - len(transformed))
        # o `summary` fala de arquivos pousados (as outras DAGs baixam e pousam); aqui o
        # arquivo já estava no raw, e o número é o de cargas que a DAG pegou para converter
        body = body.replace("Arquivos pousados em raw", "Cargas do raw a converter", 1)
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[%s] report\n%s", estaticos.DAG_ID, body)
        if failed:
            raise AirflowFailException(
                "conversão dos dados estáticos com erro; veja o resumo no log"
            )

    report(transform.expand(key=listar()))


dag_instance = dados_estaticos_dag()

import logging
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from botocore.config import Config

from plugins.datalake import contract, estaticos
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.tasks import Lake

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
    # todo dia às 00:00 de Brasília (03:00 UTC), antes da mcid_cosmos_dag (01:00): a carga subida
    # durante o dia entra no dbt seguinte sem ninguém disparar. Sem carga nova, uma listagem e
    # uma leitura do controle, e o report termina skipped (como a lake_transform_dag)
    schedule="@daily",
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
    (`plugins/datalake/estaticos.py`). O que não tem contrato fica no raw. Roda todo dia;
    o disparo manual serve para limitar a grupos ou chaves e para o ensaio.
    O `scripts/estaticos_para_staging.py` faz o mesmo sem o Airflow, com o mesmo controle.

    Params: `grupos` (ex. ["conjuntura_manual"]) limita a esses grupos, vazio = todos;
    `chaves` (chaves completas do raw) converte só essas, mesmo as já convertidas;
    `dry_run` lê o raw de verdade, grava a staging em snh/staging_dryrun/ e não grava o
    controle.
    """

    @task
    @fail_fast_on_missing_config
    def listar() -> list:
        """Itens a converter como retorno (o que o `transform` expande), cada um com as linhas
        da carga anterior: o controle é lido só aqui. A listagem vai para o XCom `result`, que
        o `report` lê."""
        ctx = get_current_context()
        params = ctx["params"]
        lake = _lake()
        try:
            result, itens = estaticos.listar(
                lake.hook, lake.bucket, params["grupos"], params["chaves"], contract.load()
            )
        except ValueError as error:  # parâmetro errado: tentar de novo não resolve
            raise AirflowFailException(str(error)) from error
        ctx["ti"].xcom_push(key="result", value=result)
        return itens

    @task(pool="lake_conversao")
    @fail_fast_on_missing_config
    def transform(item: dict) -> list:
        ctx = get_current_context()
        lake = _lake()
        return estaticos.converter(
            lake,
            lake.hook,
            lake.bucket,
            item,
            ctx["run_id"],
            not ctx["params"]["dry_run"],
            contract.load(),
        )

    @task(trigger_rule="all_done")
    def report(transformed: list) -> None:
        ctx = get_current_context()
        listed = ctx["ti"].xcom_pull(task_ids="listar", key="result") or {
            "keys": [],
            "errors": ["a task listar falhou antes de terminar; veja o log dela"],
        }
        resumo = estaticos.relatorio(listed, transformed)
        if resumo is None:
            raise AirflowSkipException("nada novo no raw dos grupos escolhidos")
        body, failed, notable = resumo
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[%s] report\n%s", estaticos.DAG_ID, body)
        if failed:
            raise AirflowFailException(
                "conversão dos dados estáticos com erro; veja o resumo no log"
            )

    report(transform.expand(item=listar()))


dag_instance = dados_estaticos_dag()

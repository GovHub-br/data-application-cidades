import logging
from datetime import datetime, timedelta, timezone

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, get_current_context, task
from botocore.config import Config

from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.sftp import INGEST_PREFIX, MASKING_PREFIX
from plugins.datalake.tasks import CONTROL_PREFIX, compact

LAKE_CONN = "aws_default"
# Mesma Config das DAGs do SFTP (repete o 429 do gateway; tests/test_lake_429.py). Copiada:
# importar o arquivo de outra DAG a registraria aqui também (DagDuplicatedId)
LAKE_CLIENT = Config(retries={"mode": "legacy", "max_attempts": 10})
PREFIXOS = {
    "staging_log": CONTROL_PREFIX,
    "ingest_log": INGEST_PREFIX,
    "masking_log": MASKING_PREFIX,
}
# Os objetos mais novos ficam de fora: a ingestão em curso ainda grava neles
# (Control.landed_in_run lê o objeto da run) e a compactação não disputa com ela
IDADE_MINIMA = timedelta(days=2)


@dag(
    schedule="0 5 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Lucas Bottino", "retries": 1, "retry_delay": timedelta(minutes=5)},
    params={"dry_run": False},
    tags=["mcid", "cidades", "data-lake", "controle"],
)
def lake_controle_compactar_dag() -> None:
    """Compacta o controle do lake (snh/_controle/): um Parquet por prefixo, não um por linha.

    Cada run de conversão ou ingestão grava um Parquet por arquivo processado em
    staging_log/, ingest_log/ e masking_log/, e o `read_rows` baixa todos a cada chamada. O
    total só cresce, e o gateway do lake já respondeu 429 em rajada nessas leituras (#395).
    Esta DAG junta os objetos com mais de 2 dias de cada prefixo em um só
    (`<prefixo>_compactado/<timestamp>.parquet`, dentro do prefixo, então o `read_rows` o
    lê) e só depois apaga os objetos juntados. Cair entre gravar e apagar deixa linhas
    duplicadas até a próxima compactação, o que os leitores do controle toleram (conjuntos
    ou a linha mais nova). O compactado anterior entra de novo na seguinte.

    Param `dry_run`: só conta, não grava nem apaga.
    """

    @task
    @fail_fast_on_missing_config
    def compactar(prefixo: str) -> None:
        base = S3Hook(aws_conn_id=LAKE_CONN).conn_config.botocore_config
        # a Config dada ao hook substitui a do Extra da Connection: mescla, para manter o resto
        hook = S3Hook(
            aws_conn_id=LAKE_CONN, config=base.merge(LAKE_CLIENT) if base else LAKE_CLIENT
        )
        bucket = Variable.get("lake_bucket")
        limite = datetime.now(timezone.utc) - IDADE_MINIMA
        dry_run = bool(get_current_context()["params"].get("dry_run", False))
        objetos, linhas = compact(hook, bucket, prefixo, limite, dry_run)
        logging.info(
            "[lake_controle_compactar_dag] %s: %d objetos, %d linhas%s",
            prefixo, objetos, linhas, " (dry_run: nada gravado nem apagado)" if dry_run else "",
        )  # fmt: skip

    for nome, prefixo in PREFIXOS.items():
        compactar.override(task_id=f"compactar_{nome}")(prefixo)


lake_controle_compactar_dag()

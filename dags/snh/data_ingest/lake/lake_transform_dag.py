import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException
from botocore.config import Config

from plugins.datalake import contract, legacy
from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.keys import LEGACY_PREFIXES
from plugins.datalake.tasks import CONTROL_PREFIX, Lake, read_rows, record
from plugins.datalake.tasks import transform as transform_key

LAKE_CONN = "aws_default"
# O gateway do lake responde 429 em rajada, numa página sem código de erro: só o modo legacy
# do boto tenta de novo pelo status HTTP (tests/test_lake_429.py)
LAKE_CLIENT = Config(retries={"mode": "legacy", "max_attempts": 10})


def _lake() -> Lake:
    # a Config dada ao hook substitui a do Extra da Connection: mescla, para manter o resto
    base = S3Hook(aws_conn_id=LAKE_CONN).conn_config.botocore_config
    config = base.merge(LAKE_CLIENT) if base else LAKE_CLIENT
    return Lake(S3Hook(aws_conn_id=LAKE_CONN, config=config), Variable.get("lake_bucket"))


def _mascarar(context=None) -> bool:
    """Variable `lake_mascaramento`: só "false" desliga; sem ela, mascara (o lab não pode
    publicar PII na staging por esquecimento)."""
    return str(Variable.get("lake_mascaramento", default="true")).strip().lower() != "false"


@dag(
    schedule="@daily",
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "Gustavo",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    params={
        "dry_run": False,
        "limit": 0,
        "pattern": "",
        "only_ext": "",
        "max_size_mb": 0,
        "files": [],
    },
    tags=["mcid", "cidades", "data-lake", "transform"],
)
def lake_transform_dag() -> None:  # noqa: C901 - as tasks da DAG ficam dentro dela
    """Canal manual do lake: snh/raw/sftp/ e snh/raw/sharepoint/ -> snh/staging/.

    Os arquivos do SharePoint (e os do SFTP anteriores à sftp_ingest_dag) sobem à mão, sem
    pasta `load_id=`. A staging espelha a chave da raw, e os sources do dbt leem esses caminhos.
    Chaves com `load_id=` são das DAGs de ingestão e ficam de fora. O desenho segue o da
    sftp_ingest_dag (plugins/datalake/legacy.py):

    mascarar_pii (opcional) -> listar -> converter (uma task por arquivo) -> report -> dbt

    - `mascarar_pii` mascara a raw no lugar e grava a tag que libera a staging. Só roda com a
      Variable `lake_mascaramento` diferente de "false": no lab sim, no ministério não. Desligada,
      a task aparece como skipped, a conversão não exige a tag e o .mdb vai sem máscara.
    - `listar` lê o controle (snh/_controle/staging_log/, o mesmo das DAGs de ingestão) e passa
      adiante só o objeto novo ou alterado: ETag já convertido é pulado sem download.
    - `converter` usa o contrato ODCS quando existe (quarentena se divergir) e, sem contrato,
      a conversão genérica, como sempre. Baixa só a versão listada: objeto regravado depois
      da `listar` vira `error` e volta na execução seguinte. Grava o registro com o ETag.
    - `report` resume no log e falha com erro ou quarentena. Se nada entrou na staging, fica
      skipped e o dbt não é disparado (o mcid_cosmos_dag tem o próprio horário).

    `max_active_runs=1` porque o mascaramento sobrescreve a raw no lugar.

    Params (para disparo manual; o schedule usa os defaults):

    - `dry_run`  não sobrescreve nada: o mascaramento grava a prévia em `snh/masked_dryrun/`,
                 a conversão em `snh/staging_dryrun/`, e o controle não registra nada.
    - `limit`    converte no máximo N objetos (0 = sem limite) e limita o mascaramento a N.
    - `pattern`  só objetos cuja key contenha o texto; a conversão aceita vários, separados
                 por vírgula.
    - `only_ext` só estas extensões, separadas por vírgula (ex.: "csv,txt").
    - `max_size_mb` pula objetos maiores que N MB (0 = sem limite): carrega a cauda leve
                 antes dos gigantes do CadÚnico; a execução seguinte pega o que ficou.
    - `files`    keys completas da raw a reconverter, mesmo já convertidas (ex.: depois de
                 corrigir um contrato). Ignora os outros filtros.
    """

    @task.run_if(_mascarar, skip_message="mascaramento desligado (Variable lake_mascaramento)")
    @task
    def mascarar_pii() -> None:
        """Mascara PII (CPF/NIS/nome/endereço) nos objetos novos do canal, in-place.

        Roda o script em processo próprio: o modo paralelo cria os filhos com spawn, que
        reexecutam o __main__ do pai. Dentro da task, o __main__ é o binário do Airflow,
        que quebra sem acesso ao banco. Objeto com erro fica sem tag e a staging o pula.
        """
        p = get_current_context()["params"]
        comando = [
            sys.executable,
            f"{os.environ['AIRFLOW_REPO_BASE']}/scripts/mascarar_lake.py",
            "--limit", str(int(p.get("limit") or 0)),
            "--pattern", str(p.get("pattern") or ""),
            "--only-ext", str(p.get("only_ext") or ""),
            "--max-size-mb", str(int(p.get("max_size_mb") or 0)),
        ]  # fmt: skip
        if not p.get("dry_run", False):
            comando.append("--apply")
        subprocess.run(comando, check=True)

    # none_failed: roda com o mascaramento desligado (skipped), nunca depois de ele falhar
    @task(trigger_rule="none_failed")
    @fail_fast_on_missing_config
    def listar() -> list:
        """Itens a converter (o que `converter` mapeia); o resumo vai no XCom `result`."""
        ctx = get_current_context()
        p = ctx["params"]
        lake = _lake()
        client = lake.hook.get_conn()
        paginas = client.get_paginator("list_objects_v2")
        listagem = [
            {"key": o["Key"], "size": o["Size"], "etag": o["ETag"].strip('"')}
            for prefixo in LEGACY_PREFIXES
            for pagina in paginas.paginate(Bucket=lake.bucket, Prefix=prefixo)
            for o in pagina.get("Contents", [])
        ]
        mascarar = _mascarar()

        def liberado(key: str) -> bool:
            try:
                tags = client.get_object_tagging(Bucket=lake.bucket, Key=key)["TagSet"]
            except Exception:  # noqa: BLE001 — tag ilegível conta como não liberado
                logging.exception("[lake_transform_dag] tag ilegível: %s", key)
                return False
            return legacy.released({t["Key"]: t["Value"] for t in tags})

        itens, result = legacy.select(
            listagem,
            read_rows(lake.hook, lake.bucket, CONTROL_PREFIX),
            contract.load(),
            liberado if mascarar else None,
            forced=tuple(p.get("files") or ()),
            pattern=str(p.get("pattern") or ""),
            only_ext=str(p.get("only_ext") or ""),
            max_size_mb=int(p.get("max_size_mb") or 0),
            limit=int(p.get("limit") or 0),
        )
        for item in itens:
            item["mask"] = mascarar
        logging.info(
            "[lake_transform_dag] listar: %d objeto(s) no canal, %d a converter, %d sem mudança, "
            "%d sem tag do mascaramento, %d gêmeo(s) descartado(s), mascaramento %s",
            len(listagem), len(itens), result["unchanged"], len(result["held"]),
            result["twins"], "ligado" if mascarar else "desligado",
        )  # fmt: skip
        ctx["ti"].xcom_push(key="result", value=result)
        return itens

    @task(pool="lake_conversao")
    @fail_fast_on_missing_config
    def converter(item: dict) -> list:
        ctx = get_current_context()
        dry = bool(ctx["params"]["dry_run"])
        lake = _lake()
        recs = transform_key(
            lake,
            item["key"],
            ctx["run_id"],
            not dry,
            contract.load(),
            lambda dataset, datasets: item["previous_rows"],
            converted=frozenset((item["key"], h) for h in item["hashes"]),
            uncataloged="auto",
            etag=item["etag"],
            mascarar_mdb=item["mask"],
        )
        for rec in recs:  # o ETag listado: a próxima execução pula o objeto sem baixar
            rec["source_etag"] = item["etag"]
        if not dry:
            record(lake.hook, lake.bucket, recs)
        return [
            {k: r.get(k) for k in ("raw_key", "status", "structural", "error_message")}
            for r in recs
        ]

    @task(trigger_rule="all_done")
    def report(convertidos: list) -> None:
        ctx = get_current_context()
        result = ctx["ti"].xcom_pull(task_ids="listar", key="result")
        if result is None:
            raise AirflowFailException(
                "a task listar não terminou (ou o mascaramento falhou antes); veja o log delas"
            )
        convertidos = list(convertidos or [])
        records = [rec for recs in convertidos for rec in recs]
        body, failed, notable = legacy.report(
            result, records, len(result["keys"]) - len(convertidos)
        )
        # sem serviço de e-mail ainda: o log da task é o alerta
        log = logging.error if failed else logging.warning if notable else logging.info
        log("[lake_transform_dag] report\n%s", body)
        if failed:
            raise AirflowFailException("conversão com erro ou quarentena; veja o resumo no log")
        if not any(r["status"] == "converted" for r in records):  # skipped: o dbt não dispara
            raise AirflowSkipException("nada entrou na staging")

    executar_dbt = TriggerDagRunOperator(
        task_id="executar_dbt_apos_staging",
        trigger_dag_id="mcid_cosmos_dag",
        wait_for_completion=False,
        reset_dag_run=False,
    )

    # A ordem é obrigatória: a conversão lê a raw como está, e antes do mascaramento
    # publicaria PII em parquet.
    itens = listar()
    mascarar_pii() >> itens
    report(converter.expand(item=itens)) >> executar_dbt


dag_instance = lake_transform_dag()

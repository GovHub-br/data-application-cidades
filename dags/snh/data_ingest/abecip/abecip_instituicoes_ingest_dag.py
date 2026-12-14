"""Consolida as competências da ABECIP por instituição financeira em staging.

O relatório mensal da ABECIP traz a abertura do financiamento imobiliário por
instituição — a tabela que o boletim publica na seção de crédito. Ela é
extraída por outro time, que grava uma competência por diretório em
`snh/raw/abecip/<AAAA-MM>/financiamentos_por_instituicao.json`.

A DAG lê TODAS as competências presentes no raw e grava uma carga completa em
`load_id=` (ADR-0005); a prata usa só a última. Completa de propósito: a ABECIP
revisa competências já publicadas, e uma carga incremental preservaria o número
velho ao lado do corrigido. Sem mudança no raw desde a última carga, nada é gravado.

Não busca nada na internet: consome o que o pipeline de extração já depositou. A
staging sai pelo mesmo escritor das outras ingestões (texto + linhagem, ADR-0002).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import tempfile
from datetime import datetime, timedelta

import pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException, AirflowSkipException

from plugins.datalake.config import fail_fast_on_missing_config
from plugins.datalake.api import write_text_parquet
from plugins.datalake.keys import RAW_PREFIX, STAGING_PREFIX, load_id, load_id_of

PREFIX = f"{RAW_PREFIX}abecip/"
DATASET = "financiamentos_por_instituicao"
STAGING_FOLDER = f"{STAGING_PREFIX}abecip/{DATASET}/"
RAW_KEY = re.compile(rf"^{PREFIX}(\d{{4}}-\d{{2}})/{DATASET}\.json$")


def _conferir(competencias: int, linhas: int) -> None:
    """Guarda contra regressão silenciosa da extração, antes de gravar.

    Uma competência que some do raw, ou um arquivo que chega vazio, faria o parquet
    encolher sem erro nenhum, e o gold passaria a mostrar uma série mais curta como se
    fosse o mundo. Reprovada, a carga não é gravada e a última boa continua valendo.
    """
    if competencias < 2:
        raise AirflowFailException(
            f"Só {competencias} competência(s) no raw: a série da "
            "abertura por instituição exige histórico, não um mês solto."
        )
    if linhas < competencias * 10:
        raise AirflowFailException(
            f"{linhas} linhas para {competencias} "
            "competências é pouco: o relatório traz dezenas de linhas por mês."
        )


def _md5_da_ultima_carga(hook: S3Hook, bucket: str) -> str | None:
    cargas = [k for k in hook.list_keys(bucket, STAGING_FOLDER) or [] if load_id_of(k)]
    if not cargas:
        return None
    ultima = max(cargas, key=load_id_of)
    return hook.get_conn().head_object(Bucket=bucket, Key=ultima)["Metadata"].get("md5")


@dag(
    dag_id="abecip_instituicoes_ingest_dag",
    schedule="0 7 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "Lucas Bottino", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["conjuntura", "abecip", "ingestao"],
    description=(
        "Consolida snh/raw/abecip/<competência>/financiamentos_por_instituicao.json "
        "em snh/staging/abecip/financiamentos_por_instituicao/load_id=<id>/"
    ),
)
def abecip_instituicoes_ingest_dag() -> None:
    @task
    @fail_fast_on_missing_config
    def consolidar() -> dict:
        hook, bucket = S3Hook(aws_conn_id="aws_default"), Variable.get("lake_bucket")
        competencias = {
            m.group(1): key
            for key in hook.list_keys(bucket, PREFIX) or []
            if (m := RAW_KEY.match(key))
        }
        if not competencias:
            raise AirflowFailException(
                "Nenhuma competência encontrada em snh/raw/abecip/. A extração do "
                "relatório mensal não depositou nada — não há o que consolidar."
            )

        registros, digest = [], hashlib.md5()
        for competencia, key in sorted(competencias.items()):
            corpo = hook.read_key(key, bucket).encode("utf-8")
            digest.update(competencia.encode() + corpo)  # a pasta também vira dado
            conteudo = json.loads(corpo)
            linhas = (
                conteudo
                if isinstance(conteudo, list)
                else next((v for v in conteudo.values() if isinstance(v, list)), [])
            )
            if not linhas:
                raise AirflowFailException(f"Competência {competencia} veio sem registros")
            for linha in linhas:
                # a competência do diretório manda: o campo interno já veio
                # divergente do caminho em extrações anteriores
                registros.append({**linha, "competencia_referencia": competencia})

        _conferir(len(competencias), len(registros))
        md5 = digest.hexdigest()
        if md5 == _md5_da_ultima_carga(hook, bucket):
            raise AirflowSkipException("o raw é igual ao da última carga")

        load = load_id(get_current_context()["dag_run"].run_after)  # o mesmo num retry
        with tempfile.TemporaryDirectory(dir=os.environ.get("LAKE_TMPDIR")) as work:
            dst = os.path.join(work, f"{DATASET}.parquet")
            write_text_parquet(
                pd.DataFrame(registros), dst, f"{PREFIX}*/{DATASET}.json", md5, load,
            )  # fmt: skip
            key = f"{STAGING_FOLDER}load_id={load}/{DATASET}.parquet"
            hook.get_conn().upload_file(dst, bucket, key, ExtraArgs={"Metadata": {"md5": md5}})

        logging.info(
            "[abecip_instituicoes_ingest_dag] %d competências (%s a %s), %d linhas",
            len(competencias), min(competencias), max(competencias), len(registros),
        )  # fmt: skip
        return {
            "competencias": len(competencias),
            "de": min(competencias),
            "ate": max(competencias),
            "linhas": len(registros),
        }

    consolidar()


dag_instance = abecip_instituicoes_ingest_dag()

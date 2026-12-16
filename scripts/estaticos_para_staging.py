"""Converte para a staging os dados estáticos postos à mão no raw: a dados_estaticos_dag sem o Airflow.

Faz o mesmo que a DAG, com as mesmas funções (plugins/datalake/estaticos.py) e o mesmo
controle (snh/_controle/staging_log/): o que um converte, o outro não converte de novo.
Existe porque o Airflow do mcid anda instável (12/2026); roda da máquina de quem subiu o dado.

Sem --apply é o ensaio, o `dry_run` da DAG: lê o raw de verdade, grava a staging em
snh/staging_dryrun/ e não grava o controle. --grupos e --chaves são os parâmetros da DAG:
sem eles, todas as cargas novas dos grupos; com --chaves, só essas, mesmo as já convertidas.
Uma carga com erro não para as outras. O resumo do fim é o report da DAG, e a saída é 1 quando
ele falha.

As credenciais do lake vêm do ambiente (DL_ENDPOINT, DL_ACCESS_KEY, DL_SECRET_KEY, DL_BUCKET),
de um arquivo passado ao uv: o lake é o desse arquivo.

    uv run --env-file .env python scripts/estaticos_para_staging.py
    uv run --env-file .env python scripts/estaticos_para_staging.py --apply
    uv run --env-file .env python scripts/estaticos_para_staging.py --grupos portarias --apply
    uv run --env-file .env python scripts/estaticos_para_staging.py --chaves snh/raw/... --apply
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(RAIZ), str(RAIZ / "scripts")]
from plugins.datalake import contract, estaticos  # noqa: E402
from plugins.datalake.tasks import previous_rows  # noqa: E402

log = logging.getLogger("estaticos_para_staging")


class Hook:
    """As chamadas do S3Hook que a listagem e o controle fazem, sobre o boto3 do ClienteS3."""

    def __init__(self, s3):
        self.s3 = s3

    def get_conn(self):
        return self.s3

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        paginas = self.s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        return [obj["Key"] for pagina in paginas for obj in pagina.get("Contents", [])]

    def load_bytes(self, data: bytes, key: str, bucket: str, replace: bool = True) -> None:
        self.s3.put_object(Bucket=bucket, Key=key, Body=data)


def executar(
    lake, hook, bucket: str, grupos, chaves, aplicar: bool, datasets, execution_id: str
) -> tuple[str, bool] | None:
    """(resumo, se falhou), ou None quando não havia nada novo.

    `lake` é o que a conversão lê e grava (o ClienteS3), `hook` o da listagem e do controle.
    """
    listed = estaticos.listar(hook, bucket, grupos, chaves, datasets)
    anterior = previous_rows(hook, bucket)
    convertidas = []
    for n, key in enumerate(listed["keys"], 1):
        log.info("carga %d de %d: %s", n, len(listed["keys"]), key)
        try:
            recs = estaticos.converter(
                lake, hook, bucket, key, execution_id, aplicar, datasets, anterior
            )
        except Exception as exc:  # noqa: BLE001 - uma carga ruim não para as outras
            log.exception("carga %s falhou", key)
            recs = [{"raw_key": key, "status": "error", "structural": None,
                     "error_message": f"{type(exc).__name__}: {exc}"[:500]}]  # fmt: skip
        convertidas.append(recs)
    resumo = estaticos.relatorio(listed, convertidas)
    return None if resumo is None else resumo[:2]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--grupos", nargs="+", default=[], help="só estes grupos do raw")
    parser.add_argument(
        "--chaves", nargs="+", default=[], help="só estas chaves do raw, mesmo já convertidas"
    )
    parser.add_argument("--apply", action="store_true", help="grava a staging e o controle")
    args = parser.parse_args()
    datasets = contract.load()
    try:
        estaticos.escolher(args.grupos, datasets)
    except ValueError as exc:
        parser.error(str(exc))
    # antes do import da conversão: com um handler na raiz, ela não grava log em scripts/
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"
    )
    # o retry da DAG (LAKE_CLIENT): o RustFS responde 429 sem código de throttling, e só o
    # modo legacy do boto tenta de novo por status HTTP
    os.environ.setdefault("AWS_RETRY_MODE", "legacy")
    os.environ.setdefault("AWS_MAX_ATTEMPTS", "10")
    from plugins.cliente_s3 import ClienteS3

    lake = ClienteS3()
    hook = Hook(lake.s3)
    print(
        f"lake: {lake.bucket} em {lake.s3.meta.endpoint_url}"
        + ("" if args.apply else " (ensaio, staging em snh/staging_dryrun/: use --apply)")
    )
    execution_id = f"script__{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%S}"
    resultado = executar(
        lake, hook, lake.bucket, args.grupos, args.chaves, args.apply, datasets, execution_id
    )
    if resultado is None:
        print("nada novo no raw dos grupos escolhidos")
        return
    body, failed = resultado
    print(body)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

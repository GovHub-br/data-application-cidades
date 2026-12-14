"""Copia as tabelas de controle do DW (`lake.*`) para os Parquets de controle no lake.

As DAGs de ingestão (plugins/datalake) guardam o controle em `snh/_controle/`, ao lado do
que pousam e convertem; o schema `lake` do DW fica com o controle do que roda no banco (o
`_dbt_log`). Sem o histórico do banco, a sftp_ingest_dag baixaria de novo tudo o que já
pousou. Este script grava cada tabela como um Parquet em
`snh/_controle/<log>/migracao_postgres/`, pelo mesmo `write_rows` das DAGs, e relê o lake
pelo `Control` e pelo `previous_rows` para conferir com o que o banco responderia.

Rodar com as DAGs de ingestão pausadas, logo antes de elas passarem a ler o lake: o que
gravarem no banco depois fica de fora. Rodar de novo é seguro (regrava o mesmo arquivo).
Sem `--apply`, grava em memória e só confere.

    uv run python scripts/migrar_controle_para_lake.py            # .env com DL_* e DB_DW_*_MCID
    uv run python scripts/migrar_controle_para_lake.py --apply
"""

from __future__ import annotations

import argparse
import io
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import boto3
import psycopg2
from botocore.config import Config
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugins.datalake.keys import LAKE_ROOT  # noqa: E402
from plugins.datalake.sftp import (  # noqa: E402
    INGEST_FIELDS,
    INGEST_PREFIX,
    MASKING_FIELDS,
    MASKING_PREFIX,
    Control,
)
from plugins.datalake.tasks import (  # noqa: E402
    CONTROL_PREFIX,
    STAGING_FIELDS,
    read_rows,
    write_rows,
)

RUN = "migracao_postgres"
# tabela do banco -> (prefixo no lake, colunas que as DAGs gravam)
TABLES = {
    "_ingest_minio_log": (INGEST_PREFIX, INGEST_FIELDS),
    "_masking_log": (MASKING_PREFIX, MASKING_FIELDS),
    # o ETag deixa a lake_transform_dag pular sem baixar o objeto já convertido
    "_staging_log": (CONTROL_PREFIX, [*STAGING_FIELDS, "source_etag", "created_at"]),
}
JSON_COLUMNS = {"masked_columns", "column_map"}  # jsonb no banco, texto JSON no lake


class S3:
    """As chamadas do S3Hook que read_rows e write_rows usam, sobre o boto3."""

    def __init__(self):
        endpoint = os.environ["DL_ENDPOINT"]
        self.s3 = boto3.resource(
            "s3",
            endpoint_url=endpoint if "://" in endpoint else f"http://{endpoint}",
            aws_access_key_id=os.environ["DL_ACCESS_KEY"],
            aws_secret_access_key=os.environ["DL_SECRET_KEY"],
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        return [o.key for o in self.s3.Bucket(bucket).objects.filter(Prefix=prefix)]

    def get_key(self, key: str, bucket: str):
        return self.s3.Object(bucket, key)

    def get_conn(self):
        return self.s3.meta.client

    def load_bytes(self, data: bytes, key: str, bucket: str, replace: bool = False) -> None:
        self.s3.Object(bucket, key).put(Body=data)


class Memory:
    """A mesma interface em memória: o dry-run."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        return [k for k in self.objects if k.startswith(prefix)]

    def get_key(self, key: str, bucket: str):
        body = self.objects[key]
        return SimpleNamespace(get=lambda: {"Body": io.BytesIO(body)})

    def get_conn(self):
        objects = self.objects
        return SimpleNamespace(get_object=lambda Bucket, Key: {"Body": io.BytesIO(objects[Key])})

    def load_bytes(self, data: bytes, key: str, bucket: str, replace: bool = False) -> None:
        self.objects[key] = data


def _value(column: str, value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc)
    if column in JSON_COLUMNS and value is not None:
        return json.dumps(value)
    return value


def export(conn, hook, bucket: str) -> dict[str, int]:
    """Um Parquet por tabela em <prefixo>migracao_postgres/; devolve as linhas de cada uma."""
    counts = {}
    with conn.cursor() as cur:
        for table, (prefix, fields) in TABLES.items():
            cur.execute(f"SELECT {', '.join(fields)} FROM lake.{table} ORDER BY id")
            rows = [{f: _value(f, v) for f, v in zip(fields, row)} for row in cur.fetchall()]
            if rows:
                write_rows(hook, bucket, prefix, RUN, table, rows)
            counts[table] = len(rows)
    return counts


def check(conn, hook, bucket: str, counts: dict[str, int]) -> list[str]:
    """O que o lake responde às DAGs contra o que o banco respondia; devolve as divergências."""
    problems = []
    with conn.cursor() as cur:
        # as mesmas consultas do Control e do previous_rows quando liam o banco
        cur.execute(
            "SELECT split_part(sftp_path, '@', 1), EXTRACT(EPOCH FROM file_mtime)::bigint "
            "FROM lake._ingest_minio_log "
            "WHERE file_mtime IS NOT NULL AND (file_hash IS NOT NULL OR status = 'unsupported')"
        )
        db_ingested = set(cur.fetchall())
        cur.execute(
            "SELECT DISTINCT file_hash FROM lake._ingest_minio_log WHERE file_hash IS NOT NULL"
        )
        db_hashes = {r[0] for r in cur.fetchall()}
        cur.execute(
            "SELECT count(*) FROM lake._staging_log WHERE status = 'converted' AND n_linhas > 0"
        )
        db_converted = cur.fetchone()[0]

    control = Control(hook, bucket, RUN, write=False)
    lake_ingested, lake_hashes = control.ingested(), control.hashes()
    print(
        f"  arquivos já pousados (pulados pela sftp_ingest_dag): banco {len(db_ingested)}, lake {len(lake_ingested)}"
    )
    print(f"  hashes já pousados: banco {len(db_hashes)}, lake {len(lake_hashes)}")
    if missing := db_ingested - lake_ingested:
        problems.append(f"{len(missing)} arquivos pulados pelo banco não seriam pulados pelo lake")
    if missing := db_hashes - lake_hashes:
        problems.append(f"{len(missing)} hashes do banco ausentes no lake")

    staging = read_rows(hook, bucket, CONTROL_PREFIX)
    lake_converted = sum(
        1 for r in staging if r["status"] == "converted" and (r["n_linhas"] or 0) > 0
    )
    print(
        f"  conversões com linhas (variação de linhas): banco {db_converted}, lake {lake_converted}"
    )
    if lake_converted < db_converted:
        problems.append(f"{db_converted - lake_converted} conversões do banco ausentes no lake")

    for table, (prefix, _) in TABLES.items():
        landed = [k for k in hook.list_keys(bucket, prefix) if f"/{RUN}/" in k]
        rows = sum(len(read_rows(hook, bucket, k)) for k in landed)
        if rows != counts[table]:
            problems.append(f"{table}: {counts[table]} linhas no banco, {rows} no lake")
    return problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--apply", action="store_true", help="grava no lake (sem: só em memória)")
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    bucket = os.environ.get("DL_BUCKET", "data-lake-mcid")

    hook = S3() if args.apply else Memory()
    if args.apply:
        existing = hook.list_keys(bucket, f"{LAKE_ROOT}_controle/")
        print(f"arquivos de controle já em {bucket}/{LAKE_ROOT}_controle/: {len(existing)}")

    conn = psycopg2.connect(
        host=os.environ["DB_DW_HOST_MCID"],
        port=int(os.environ.get("DB_DW_PORT_MCID", 5432)),
        user=os.environ["DB_DW_USER_MCID"],
        password=os.environ["DB_DW_PASSWORD_MCID"],
        dbname=os.environ["DB_DW_DBNAME_MCID"],
    )
    conn.set_session(readonly=True)
    try:
        counts = export(conn, hook, bucket)
        print("linhas copiadas:")
        for table, n in counts.items():
            print(f"  lake.{table}: {n}")
        print("conferência (relendo o lake como as DAGs leem):")
        problems = check(conn, hook, bucket, counts)
    finally:
        conn.close()

    for problem in problems:
        print(f"DIVERGÊNCIA: {problem}")
    if not args.apply:
        print("dry-run: nada foi gravado no lake (use --apply)")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()

"""`transform` and `report` of the new ingestion (ADR-0004, ADR-0006).

`transform` converts one landed raw key through the reader of its contract. The structural
check runs at the door of staging: the conversion writes the Parquet locally, `Gate` reads
its footer (the column names exactly as the conversion normalized them) and only lets it
into staging when the contract allows. `report` sums up the run and fails it on errors.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
from collections import Counter
from datetime import datetime, timezone
from typing import Callable, Optional

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from plugins.datalake import contract, readers
from plugins.datalake.keys import LAKE_ROOT

# The staging control lives in the lake, not in a database: one Parquet per `record` call
CONTROL_PREFIX = f"{LAKE_ROOT}_controle/staging_log/"

BLOCKING = ("error", "quarantined")  # `quarantined`: only the API DAGs still emit it


class Lake:
    """The three calls the conversion makes on the lake, over an S3Hook (Connection aws_default).

    `prefix` moves every read and write below it: the dry run works under `dryrun/`.
    """

    def __init__(self, hook, bucket: str, prefix: str = ""):
        self.hook, self.bucket, self.prefix = hook, bucket, prefix

    def sample_bytes(self, key: str, n: int = 65536, inicio: int = 0) -> bytes:
        """n bytes from `inicio` (HTTP Range); empty when there are none."""
        obj = self.hook.get_key(self.prefix + key, self.bucket)
        try:
            return obj.get(Range=f"bytes={inicio}-{inicio + n - 1}")["Body"].read()
        except ClientError as exc:
            # S3 refuses a Range that starts at the end of the object, as in every empty one
            if exc.response.get("Error", {}).get("Code") == "InvalidRange":
                return b""
            raise

    def baixar_para_tempfile(
        self, key: str, suffix: str = "", tmpdir: Optional[str] = None, etag: Optional[str] = None
    ) -> str:
        """The object in a local file, keeping its name (openpyxl refuses a workbook without
        the .xlsx extension).

        With `etag` (the listed one), an object rewritten since the listing raises instead of
        being downloaded; s3transfer pins the version it starts with across the parts.
        """
        if etag is not None:
            head = self.hook.head_object(self.prefix + key, self.bucket) or {}
            current = str(head.get("ETag", "")).strip('"')
            if current != etag.strip('"'):
                raise RuntimeError(f"{key} mudou desde a listagem (ETag {etag} -> {current})")
        # shortcut: the conversion removes the file but not its airflow_tmp_dir_*; clean LAKE_TMPDIR if it piles up
        return self.hook.download_file(
            self.prefix + key, self.bucket, local_path=tmpdir, preserve_file_name=True
        )

    def upload_arquivo(self, path: str, key: str) -> str:
        self.hook.load_file(path, self.prefix + key, bucket_name=self.bucket, replace=True)
        return key


def _rel(staging_key: str) -> str:
    """The key without the root and its first folder: snh/staging/ and snh/staging_dryrun/
    name the same table."""
    return staging_key.removeprefix(LAKE_ROOT).split("/", 1)[-1]


class Gate:
    """Stands in for the lake while the conversion runs; records the contract verdict of each Parquet.

    The contract never blocks: a divergent Parquet goes up too, flagged in the record."""

    def __init__(self, lake, dataset: contract.Dataset, previous_rows: Optional[int]):
        self.lake, self.dataset, self.previous_rows = lake, dataset, previous_rows
        self.verdicts: dict[str, tuple[str, dict]] = {}

    def __getattr__(self, name):
        return getattr(self.lake, name)

    def upload_arquivo(self, path: str, key: str) -> str:
        meta = pq.read_metadata(path)
        header = [c for c in meta.schema.names if not c.startswith("_")]  # lineage out
        verdict = contract.structural_status(
            header, self.dataset, meta.num_rows, self.previous_rows
        )
        self.verdicts[_rel(key)] = verdict
        self.lake.upload_arquivo(path, key)
        return key


GONE = {"NoSuchKey", "404"}


def _read_table(client, bucket: str, key: str) -> Optional[pa.Table]:
    """One control Parquet; None when it vanished (the compaction deleted it)."""
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in GONE:
            return None
        raise
    # sem threads: arquivos pequenos, e o pool do read_table aborta o processo na saída
    return pq.read_table(io.BytesIO(body), use_threads=False)


def read_rows(hook, bucket: str, prefix: str) -> list[dict]:
    """Every row of the control Parquets below `prefix`."""
    # shortcut: o número de GetObject cresce com as runs entre duas compactações (`compact`,
    # lake_controle_compactar_dag); particionar por pasta se o volume diário já pesar
    # GetObject direto: o S3Hook.get_key faz um HeadObject antes de cada leitura (obj.load()),
    # o que dobra as chamadas e já levou o storage a responder 429 (Too Many Requests)
    client = hook.get_conn()
    for _ in range(3):
        rows = []
        for key in hook.list_keys(bucket, prefix) or []:
            table = _read_table(client, bucket, key)
            # sumiu: a compactação já gravou o compactado (que não estava na listagem) e apagou
            # este; pular perderia as linhas dele, então relista
            if table is None:
                break
            rows += table.to_pylist()
        else:
            return rows
    raise RuntimeError(f"controle mudando durante a leitura: {prefix}")


def compact(
    hook, bucket: str, prefix: str, older_than: datetime, dry_run: bool = False
) -> tuple[int, int]:
    """Joins the control Parquets of `prefix` not modified after `older_than` into one
    (<prefix>_compactado/<UTC timestamp>.parquet), then deletes them. Returns (objects, rows).

    Previous compactions are joined again. The recent ones stay out: they are being written.
    The new object goes up before the old ones are deleted: a fall in between leaves duplicate
    rows (the control readers take sets or the newest row) until the next compaction.
    """
    # to_datetime filtra pelo LastModified (inclusive); o hook já pagina a listagem
    keys = hook.list_keys(bucket, prefix, to_datetime=older_than) or []
    if len(keys) < 2:
        return 0, 0
    client = hook.get_conn()
    tables = [t for t in (_read_table(client, bucket, k) for k in keys) if t is not None]
    # união por nome que mantém os tipos e falha se divergirem (from_pylist converteria calado)
    table = pa.concat_tables(tables, promote_options="default")
    if not dry_run:
        # shortcut: tudo em memória e um único Parquet; particionar por mês se passar de alguns GB
        buf = io.BytesIO()
        pq.write_table(table, buf)
        new_key = f"{prefix}_compactado/{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.parquet"
        hook.load_bytes(buf.getvalue(), new_key, bucket, replace=True)
        hook.delete_objects(bucket, [k for k in keys if k != new_key])
    return len(keys), table.num_rows


def rows_key(prefix: str, execution_id: str, name: str) -> str:
    """<prefix><run>/<md5(name)>.parquet: the object `write_rows` writes for that run and name."""
    run = re.sub(r"[^A-Za-z0-9_.-]", "_", execution_id or "sem_run")
    file = hashlib.md5(name.encode(), usedforsecurity=False).hexdigest()
    return f"{prefix}{run}/{file}.parquet"


def write_rows(hook, bucket: str, prefix: str, execution_id: str, name: str, rows: list) -> None:
    """`rows` as <prefix><run>/<md5(name)>.parquet: a retry with the same name rewrites it."""
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buf)
    hook.load_bytes(buf.getvalue(), rows_key(prefix, execution_id, name), bucket, replace=True)


def previous_rows(
    hook, bucket: str, rows: Optional[list] = None
) -> Callable[[contract.Dataset, list], Optional[int]]:
    """Rows of the newest converted load of a dataset, for the row-variation rule.

    `rows` are the control rows when the caller has already read them.
    """
    rows = [
        r
        for r in (read_rows(hook, bucket, CONTROL_PREFIX) if rows is None else rows)
        if r["status"] == "converted"
        and (r["n_linhas"] or 0) > 0
        and r.get("structural") != "divergent"  # a divergent load is no base for the variation rule
    ]
    rows.sort(key=lambda r: r["created_at"], reverse=True)
    matched: dict = {}  # raw key -> dataset: one match per key, however many lookups

    def find(dataset: contract.Dataset, datasets: list) -> Optional[int]:
        for r in rows:
            if r["raw_key"] not in matched:
                matched[r["raw_key"]] = contract.match(r["raw_key"], datasets)
            if matched[r["raw_key"]] == dataset:
                return r["n_linhas"]
        return None

    return find


def transform(
    lake,
    key: str,
    execution_id: str,
    apply: bool,
    datasets: list,
    previous: Callable[[contract.Dataset, list], Optional[int]],
    converted: frozenset = frozenset(),
    **options,
) -> list[dict]:
    """_staging_log records of one landed raw key; `structural` carries the drift status.

    `converted`: (raw key, md5) already in staging, skipped after the download.
    A file without contract goes through the generic reader (the contract never blocks).
    `options` go to the reader (see readers.auto).
    """
    dataset = contract.match(key, datasets)
    if dataset is None:  # converts it as the hand-uploaded channel always did
        recs = readers.convert(
            lake, key, execution_id, apply, set(converted), reader_name="auto", **options
        )
        return [{**rec, "structural": None} for rec in recs]
    gate = Gate(lake, dataset, previous(dataset, datasets))
    recs = readers.convert(
        gate, key, execution_id, apply, set(converted), reader_name=dataset.reader, **options
    )
    for rec in recs:
        status, details = gate.verdicts.get(_rel(rec["staging_key"] or ""), (None, {}))
        rec["structural"] = status
        if status == "quarantined":  # the file stays in staging: only the report flags it
            rec.update(structural="divergent", error_message=json.dumps(details)[:500])
        elif status in ("additive_drift", "known_rename"):
            rec["error_message"] = json.dumps(details)[:500]
    return recs


STAGING_FIELDS = ["execution_id", "raw_key", "staging_key", "source_hash", "n_linhas",
                  "n_colunas", "n_bad_lines", "encoding", "delimiter", "column_map", "status",
                  "error_message"]  # fmt: skip


def record(hook, bucket: str, recs: list[dict]) -> None:
    """The records of `transform` as one Parquet in snh/_controle/staging_log/<run>/.

    The newest `created_at` wins on reading, as the upsert of the old table did. A retry
    with the same keys rewrites the same file. `source_etag` is only set by the
    hand-uploaded channel, whose raw key is rewritten in place; `structural` marks a `divergent`
    load, which `previous_rows` ignores.
    """
    if not recs:
        return
    now = datetime.now(timezone.utc)
    rows = [
        {f: json.dumps(r[f]) if f == "column_map" else r[f] for f in STAGING_FIELDS}
        | {
            "source_etag": r.get("source_etag"),
            "structural": r.get("structural"),
            "created_at": now,
        }
        for r in recs
    ]
    keys = "\n".join(sorted(r["raw_key"] for r in recs))
    write_rows(hook, bucket, CONTROL_PREFIX, recs[0]["execution_id"], keys, rows)


def summary(extracted: dict, records: list[dict], lost: int = 0) -> tuple[str, bool, bool]:
    """(plain-text report, whether the run fails, whether something needs a look).

    Keys and statuses only, never data. `lost` counts files whose ingest task left no result.
    """
    lines, failed = [], bool(extracted.get("errors")) or lost > 0
    if lost:
        lines += [
            f"Arquivos cuja task falhou sem resultado: {lost} (veja as tasks extract_load)",
            "",
        ]
    for title, items in (
        ("Erros na extração (arquivo não pousou)", extracted.get("errors")),
        ("Formato sem suporte (ficou no SFTP)", extracted.get("unsupported")),
        ("Arquivos duplicados (SFTP: mesmo conteúdo já ingerido)", extracted.get("duplicates")),
        ("Membros duplicados (já na raw, não gravados)", extracted.get("members")),
        ("Já na raw (não baixado de novo)", extracted.get("already")),  # informative
        ("Já ingeridos em outra pasta (sem download)", extracted.get("moved")),  # informative
        ("Ficaram para a próxima execução (limite de tasks)", extracted.get("left")),
        # not a failure: the file waits for the CAIXA, recorded with its hash in the control
        ("Recusados por conteúdo inválido (pedir reenvio à CAIXA)", extracted.get("rejected")),
    ):
        if items:
            lines += [f"{title}: {len(items)}", *(f"  {i}" for i in items), ""]
    by_status: dict[str, list] = {}
    for rec in records:
        status = rec.get("structural") if rec["status"] in ("converted", "dry_run") else None
        by_status.setdefault(status or rec["status"], []).append(rec)
        failed |= rec["status"] in BLOCKING
    for status, recs in sorted(by_status.items()):
        lines.append(f"{status}: {len(recs)}")
        if status == "uncataloged":  # one line per folder: a new delivery repeats every day
            folders = Counter(
                re.sub(r"/load_id=[^/]+", "", os.path.dirname(r["raw_key"])) for r in recs
            )
            lines += [f"  {folder}: {n} arquivo(s)" for folder, n in sorted(folders.items())]
        elif status != "approved":
            lines += [f"  {r['raw_key']} {r.get('error_message') or ''}".rstrip() for r in recs]
    landed = len(extracted.get("keys") or [])
    notable = (
        failed
        or bool(extracted.get("unsupported") or extracted.get("rejected") or extracted.get("left"))
        or set(by_status) - {"approved"}
    )
    return "\n".join([f"Arquivos pousados em raw: {landed}", "", *lines]), failed, bool(notable)

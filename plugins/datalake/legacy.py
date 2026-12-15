"""What the lake conversion reads from the raw of the lake, and the report.

Two channels, told apart by `select(ingested=...)`. The manual one (lake_transform_dag): the
SharePoint files, and the SFTP files from before sftp_ingest_dag, are uploaded by hand to
snh/raw/sftp/ and snh/raw/sharepoint/ without a `load_id=` folder; the DAG does not pick their
key, so the staging mirrors it as it is, and the dbt sources read those flat paths. The ingested
one (sftp_ingest_dag): the files it lands below snh/raw/sftp/ have a `load_id=` folder and were
masked before landing, so there is no masking step nor tag. The `load_id=` keys of the APIs and
of SharePoint are in neither. A divergent file never blocks: it
reaches the staging flagged `divergent` in the report. Without a contract, the manual channel
goes through the generic conversion, and a landed (ingested) file stays in raw (`uncataloged`).

The control is snh/_controle/staging_log/, shared with the ingestion DAGs. A row of this
channel carries the ETag of the object it converted, so an unchanged object is skipped without
a download (a `load_id=` key, never rewritten, is skipped by any final row); a new ETag with
bytes already converted is skipped after the download, by the md5. The rows of the old
lake._staging_log reach the lake with their ETag through scripts/migrar_controle_para_lake.py.
"""

from __future__ import annotations

import os
import re
from typing import Callable, Iterable, Optional

from plugins.datalake import contract
from plugins.datalake.keys import LEGACY_PREFIXES, RAW_PREFIX, load_id_of
from plugins.datalake.tasks import CONTROL_PREFIX, read_rows

# below Airflow's max_map_length (1024): the rest waits for the next run
MAX_KEYS = 1000
# final for the bytes they saw; `error` and `dry_run` are tried again
DONE = {
    "converted",
    "skipped_already",
    "skipped_no_header",
    "skipped_unsupported",
    "skipped_superseded",
}
BLOCKING = ("error",)
QUIET = {"approved", "converted", "dry_run", "skipped_already"}


SFTP_PREFIX = f"{RAW_PREFIX}sftp/"


def _channel(key: str, supported: set, ignored: set, ingested: bool) -> bool:
    """Whether `key` is a file of this channel that the conversion reads."""
    rel = next((key[len(p) :] for p in LEGACY_PREFIXES if key.startswith(p)), None)
    return (
        rel is not None
        and not key.endswith("/")  # folder marker
        and not os.path.basename(key).startswith("~$")  # Excel lock file
        and (
            key.startswith(SFTP_PREFIX) and bool(load_id_of(key))
            if ingested
            else not load_id_of(key)
        )
        and rel.split("/", 1)[0] not in ignored
        and os.path.splitext(key)[1].lower() in supported
    )


def _control(rows: Iterable[dict]) -> tuple[set, dict]:
    """((raw key, ETag) already final, raw key -> md5s already converted) from the control.

    A `load_id=` key is never rewritten (ADR-0005): any final row stands for it, as the pair
    (raw key, None), whatever ETag it carries (the ingestion DAG recorded none).
    """
    etags, hashes = set(), {}
    for r in rows:
        if r["status"] in DONE:
            if load_id_of(r["raw_key"]):
                etags.add((r["raw_key"], None))
            elif r.get("source_etag"):
                etags.add((r["raw_key"], r["source_etag"]))
        if r["status"] == "converted" and r["source_hash"]:
            hashes.setdefault(r["raw_key"], set()).add(r["source_hash"])
    return etags, hashes


def _name(key: str) -> str:
    """The name that orders a series, as arquivo_mais_recente.sql and fonte_lake do: what comes
    below the `load_id=` folder, without extension (the dbt compares the `.parquet` names) and
    without `_` (`2025_02_x` and `202610_x` become comparable)."""
    return os.path.splitext(re.split(r"load_id=[^/]+/", key, maxsplit=1)[-1])[0].replace("_", "")


def _superseded(pending: set, converted: set, dataset_of: dict) -> dict:
    """pending key -> (name of the newest of its series, whether it is already converted).

    Only the pending keys a newer one covers appear. With the newest converted the older are
    final (`skipped_superseded`); with the newest still pending they only wait for it.

    The newest of a dataset is the largest `_name` (then the latest load) among its pending keys
    and the ones already converted. Datasets with `historico` are out.
    """
    series: dict = {}
    for key in {*pending, *converted}:
        dataset = dataset_of.get(key)
        if dataset and not dataset.historico:
            series.setdefault((dataset.source, dataset.name), []).append(key)

    def order(key):
        return _name(key), load_id_of(key) or ""

    out = {}
    for keys in series.values():
        newest = max(keys, key=order)
        final = newest in converted
        out |= {
            k: (_name(newest), final) for k in keys if k in pending and order(k) < order(newest)
        }
    return out


def _stale(objects: dict, datasets_of: dict, done: set, rows: list[dict], active: bool) -> dict:
    """`_superseded` of the keys of the channel that have a contract and no final row yet."""
    if not active:
        return {}
    pending = {k for k in objects if (k, None) not in done and datasets_of[k]}
    converted = {r["raw_key"] for r in rows if r["status"] == "converted"} & set(objects)
    return _superseded(pending, converted, datasets_of)


def released(tags: dict) -> bool:
    """The tag the masking writes on the object once it may go to staging."""
    from plugins.cliente_s3 import TRIAGEM_LIBERADA

    return tags.get("masked") == "true" or tags.get("triagem") in TRIAGEM_LIBERADA


def select(  # noqa: C901 - a filter after the other, one linear pass
    listing: Iterable[dict],
    rows: list[dict],
    datasets: list,
    is_released: Optional[Callable[[str], bool]] = None,
    forced: Iterable[str] = (),
    pattern: str = "",
    only_ext: str = "",
    max_size_mb: int = 0,
    limit: int = 0,
    ingested: bool = False,
) -> tuple[list[dict], dict]:
    """(one item per object to convert, summary for the report) from the listing of the channel.

    `listing`: {"key", "size", "etag"} of every object below LEGACY_PREFIXES.
    `ingested`: True takes only the `load_id=` keys of raw/sftp (landed by sftp_ingest_dag,
    already masked); False only the flat keys of the manual channel.
    `rows`: the staging_log rows. `is_released`: with masking on, whether the masking let the
    key into staging (a .mdb is masked in the conversion itself); None with masking off.
    `ingested` also keeps a series to its newest file: the older pending keys of a dataset
    without `historico` (contract) go to `result["superseded"]`, not converted; the ones older
    than a newest already converted also go to `superseded_final` (`mark_superseded` gives them a
    final row), the others wait for the pending newest. `forced` keys skip the control and the filters. `pattern` takes
    several substrings separated by commas (any of them).
    """
    # shortcut: scripts/conversao se importa pelo nome curto, como no tasks.transform
    from conversao.config import PASTAS_IGNORADAS, SUPORTADAS, SUPPORTED_MDB
    from conversao.gemeos import _descartar_gemeos
    from plugins.datalake.tasks import previous_rows

    objects = {
        o["key"]: o for o in listing if _channel(o["key"], SUPORTADAS, PASTAS_IGNORADAS, ingested)
    }
    # one Parquet per data: twins are dropped before any filter, so the winner never depends
    # on how a run was cut. Not among the `load_id=` keys: each load is its own delivery, and
    # one of them must not hide another
    flat = [(k, o["size"]) for k, o in objects.items()]
    kept, twins = (flat, []) if ingested else _descartar_gemeos(flat)
    wanted = set(forced)
    missing = wanted - {k for k, _ in kept}
    result = {
        "keys": [],
        "held": [],
        "errors": [f"{k}: não está entre os arquivos do canal manual" for k in sorted(missing)],
        "twins": len(twins),
        "uncataloged": 0,
        "unchanged": 0,
        "superseded": [],  # pending keys a newer file of the series makes useless (ingested only)
        "superseded_by": {},  # key -> name of that newer file
        "superseded_final": [],  # of those, the ones whose newer file is converted: final row
        "left": 0,
    }
    patterns = [p.strip() for p in pattern.split(",") if p.strip()]
    exts = {"." + e.strip().lstrip(".").lower() for e in only_ext.split(",") if e.strip()}
    (done, hashes), previous = _control(rows), previous_rows(None, "", rows)
    datasets_of = {k: contract.match(k, datasets) for k, _ in kept}
    # only the SFTP channel keeps a series to its newest file: the manual one has no loads
    stale = _stale(objects, datasets_of, done, rows, ingested and not wanted)
    items: list[dict] = []
    for key, size in kept:
        obj, ext = objects[key], os.path.splitext(key)[1].lower()
        if wanted and key not in wanted:
            continue
        if not wanted:
            if patterns and not any(p in key for p in patterns):
                continue
            if (exts and ext not in exts) or (max_size_mb and size > max_size_mb * 2**20):
                continue
            if (key, obj["etag"]) in done or (key, None) in done:
                result["unchanged"] += 1
                continue
        dataset = datasets_of[key]
        if ingested and dataset is None:  # no contract: a landed file stays in raw (ADR-0006)
            result["uncataloged"] += 1
            continue
        if key in stale:  # the bronze reads only the newest: this one leaves the queue unconverted
            result["superseded"].append(key)
            result["superseded_by"][key], final = stale[key]
            if final:
                result["superseded_final"].append(key)
            continue
        if len(items) >= (min(limit, MAX_KEYS) if limit else MAX_KEYS):
            result["left"] += 1
            continue
        # shortcut: libera pela pasta load_id=, não pelo masking_log; se aparecer carga copiada à
        # mão em load_id=, checar o masking_log
        if (
            is_released is not None
            and not ingested  # landed already masked: no tag to wait for
            and ext not in SUPPORTED_MDB
            and not is_released(key)
        ):
            result["held"].append(key)
            continue
        items.append(
            {
                "key": key,
                "etag": obj["etag"],
                "hashes": [] if wanted else sorted(hashes.get(key, ())),
                "previous_rows": previous(dataset, datasets) if dataset else None,
            }
        )
    result["keys"] = [i["key"] for i in items]
    return items, result


def report(result: dict, records: list[dict], lost: int = 0) -> tuple[str, bool, bool]:
    """(plain-text report, whether the run fails, whether something needs a look).

    Keys and statuses only, never data. `approved` went through a contract, `converted`
    had none. `lost` counts conversion tasks that left no record.
    """
    failed = bool(result.get("errors")) or lost > 0
    lines = [
        f"Objetos novos ou alterados: {len(result.get('keys') or [])}",
        f"Sem mudança desde a última conversão: {result.get('unchanged', 0)}",
        "",
    ]
    if result.get("superseded"):  # informative: nothing to fix
        lines += [
            f"Superados por um arquivo mais recente (sem conversão): {len(result['superseded'])}",
            "",
        ]
    if result.get("uncataloged"):
        lines += [f"Sem contrato (ficam na raw): {result['uncataloged']}", ""]
    if lost:
        lines += [f"Conversões que falharam sem registro: {lost} (veja as tasks de conversão)", ""]
    for title, items in (
        ("Erros", result.get("errors")),
        ("Sem a tag do mascaramento (fora da staging até ser liberado)", result.get("held")),
    ):
        if items:
            lines += [f"{title}: {len(items)}", *(f"  {i}" for i in items), ""]
    if result.get("left"):
        lines += [f"Ficaram para a próxima execução (limite de tasks): {result['left']}", ""]
    groups: dict[str, list] = {}
    for rec in records:
        converted = rec["status"] in ("converted", "dry_run")
        groups.setdefault((converted and rec.get("structural")) or rec["status"], []).append(rec)
        failed |= rec["status"] in BLOCKING
    for status, recs in sorted(groups.items()):
        lines.append(f"{status}: {len(recs)}")
        if status not in QUIET:
            lines += [f"  {r['raw_key']} {r.get('error_message') or ''}".rstrip() for r in recs]
    notable = failed or bool(result.get("held") or result.get("left")) or bool(set(groups) - QUIET)
    return "\n".join(lines), failed, notable


def listing(lake, ingested: bool) -> list[dict]:
    """{"key", "size", "etag"} of the raw objects of the channel (`select` filters further)."""
    pages = lake.hook.get_conn().get_paginator("list_objects_v2")
    return [
        {"key": o["Key"], "size": o["Size"], "etag": o["ETag"].strip('"')}
        for prefix in ((SFTP_PREFIX,) if ingested else LEGACY_PREFIXES)
        for page in pages.paginate(Bucket=lake.bucket, Prefix=prefix)
        for o in page.get("Contents", [])
    ]


def plan(lake, ingested: bool, is_released=None, **filters) -> tuple[list[dict], dict, int]:
    """(items to convert, `select` summary, objects listed): the listing and the control read."""
    objects = listing(lake, ingested)
    rows = read_rows(lake.hook, lake.bucket, CONTROL_PREFIX)
    items, result = select(
        objects, rows, contract.load(), is_released, ingested=ingested, **filters
    )
    return items, result, len(objects)


def mark_superseded(lake, result: dict, run_id: str) -> None:
    """A final row `skipped_superseded` for each key older than a newest already converted, so it
    leaves the queue; the ones that wait for a pending newest keep none (it may still fail). Same record format as `convert`; the caller never calls it in a dry run."""
    from conversao.processamento import _novo_registro  # shortcut: nome curto, como em `select`
    from plugins.datalake.tasks import record

    recs = []
    for key in result.get("superseded_final") or []:
        rec = _novo_registro(run_id, key)
        rec.update(status="skipped_superseded")
        rec["error_message"] = f"superado por {result['superseded_by'][key]}"[:500]
        recs.append(rec)
    record(lake.hook, lake.bucket, recs)


def convert(lake, item: dict, run_id: str, apply: bool) -> list[dict]:
    """Converts one selected object and records it in the control (when `apply`).

    The contract when there is one (a divergence only flags the record), the generic reader
    otherwise. The listed ETag goes in the record: the next run skips the object undownloaded.
    """
    from plugins.datalake.tasks import record
    from plugins.datalake.tasks import transform as transform_key

    recs = transform_key(
        lake,
        item["key"],
        run_id,
        apply,
        contract.load(),
        lambda dataset, datasets: item["previous_rows"],
        converted=frozenset((item["key"], h) for h in item["hashes"]),
        etag=item["etag"],
        mascarar_mdb=item.get("mask", True),
    )
    for rec in recs:
        rec["source_etag"] = item["etag"]
    if apply:
        record(lake.hook, lake.bucket, recs)
    return [
        {k: r.get(k) for k in ("raw_key", "status", "structural", "error_message")} for r in recs
    ]


def anything_converted(converted: Iterable[list[dict]]) -> bool:
    """Whether any record of the mapped conversions reached the staging: what triggers the dbt."""
    return any(r["status"] == "converted" for recs in converted or [] for r in recs or [])

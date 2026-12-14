"""The hand-uploaded channel of the lake (lake_transform_dag): what to convert, and the report.

The SharePoint files, and the SFTP files from before sftp_ingest_dag, are uploaded by hand to
snh/raw/sftp/ and snh/raw/sharepoint/ without a `load_id=` folder. The DAG does not pick their
key, so the staging mirrors it as it is, and the dbt sources read those flat paths. Keys with
`load_id=` belong to the ingestion DAGs and are left out.

The control is snh/_controle/staging_log/, shared with the ingestion DAGs. A row of this
channel carries the ETag of the object it converted, so an unchanged object is skipped without
a download; a new ETag with bytes already converted is skipped after the download, by the md5.
The rows of the old lake._staging_log reach the lake with their ETag through
scripts/migrar_controle_para_lake.py.
"""

from __future__ import annotations

import os
from typing import Callable, Iterable, Optional

from plugins.datalake import contract
from plugins.datalake.keys import LEGACY_PREFIXES, load_id_of

# below Airflow's max_map_length (1024): the rest waits for the next run
MAX_KEYS = 1000
# final for the bytes they saw; `error` and `dry_run` are tried again, a quarantine only
# through `files`
DONE = {"converted", "skipped_already", "skipped_no_header", "skipped_unsupported", "quarantined"}
BLOCKING = ("error", "quarantined")
QUIET = {"approved", "converted", "dry_run", "skipped_already"}


def _channel(key: str, supported: set, ignored: set) -> bool:
    """Whether `key` is a file of this channel that the conversion reads."""
    rel = next((key[len(p) :] for p in LEGACY_PREFIXES if key.startswith(p)), None)
    return (
        rel is not None
        and not key.endswith("/")  # folder marker
        and not os.path.basename(key).startswith("~$")  # Excel lock file
        and not load_id_of(key)
        and rel.split("/", 1)[0] not in ignored
        and os.path.splitext(key)[1].lower() in supported
    )


def _control(rows: Iterable[dict]) -> tuple[set, dict]:
    """((raw key, ETag) already final, raw key -> md5s already converted) from the control."""
    etags, hashes = set(), {}
    for r in rows:
        if r["status"] in DONE and r.get("source_etag"):
            etags.add((r["raw_key"], r["source_etag"]))
        if r["status"] == "converted" and r["source_hash"]:
            hashes.setdefault(r["raw_key"], set()).add(r["source_hash"])
    return etags, hashes


def released(tags: dict) -> bool:
    """The tag the masking writes on the object once it may go to staging."""
    from plugins.cliente_s3 import TRIAGEM_LIBERADA

    return tags.get("masked") == "true" or tags.get("triagem") in TRIAGEM_LIBERADA


def select(
    listing: Iterable[dict],
    rows: list[dict],
    datasets: list,
    is_released: Optional[Callable[[str], bool]] = None,
    forced: Iterable[str] = (),
    pattern: str = "",
    only_ext: str = "",
    max_size_mb: int = 0,
    limit: int = 0,
) -> tuple[list[dict], dict]:
    """(one item per object to convert, summary for the report) from the listing of the channel.

    `listing`: {"key", "size", "etag"} of every object below LEGACY_PREFIXES.
    `rows`: the staging_log rows. `is_released`: with masking on, whether the masking let the
    key into staging (a .mdb is masked in the conversion itself); None with masking off.
    `forced` keys skip the control and the filters. `pattern` takes several substrings
    separated by commas (any of them).
    """
    # shortcut: scripts/conversao se importa pelo nome curto, como no tasks.transform
    from conversao.config import PASTAS_IGNORADAS, SUPORTADAS, SUPPORTED_MDB
    from conversao.gemeos import _descartar_gemeos
    from plugins.datalake.tasks import previous_rows

    objects = {o["key"]: o for o in listing if _channel(o["key"], SUPORTADAS, PASTAS_IGNORADAS)}
    # one Parquet per data: twins are dropped before any filter, so the winner never depends
    # on how a run was cut
    kept, twins = _descartar_gemeos([(k, o["size"]) for k, o in objects.items()])
    wanted = set(forced)
    missing = wanted - {k for k, _ in kept}
    result = {
        "keys": [],
        "held": [],
        "errors": [f"{k}: não está entre os arquivos do canal manual" for k in sorted(missing)],
        "twins": len(twins),
        "unchanged": 0,
        "left": 0,
    }
    patterns = [p.strip() for p in pattern.split(",") if p.strip()]
    exts = {"." + e.strip().lstrip(".").lower() for e in only_ext.split(",") if e.strip()}
    (done, hashes), previous = _control(rows), previous_rows(None, "", rows)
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
            if (key, obj["etag"]) in done:
                result["unchanged"] += 1
                continue
        if len(items) >= (min(limit, MAX_KEYS) if limit else MAX_KEYS):
            result["left"] += 1
            continue
        if is_released is not None and ext not in SUPPORTED_MDB and not is_released(key):
            result["held"].append(key)
            continue
        dataset = contract.match(key, datasets)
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
    if lost:
        lines += [f"Conversões que falharam sem registro: {lost} (veja as tasks converter)", ""]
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

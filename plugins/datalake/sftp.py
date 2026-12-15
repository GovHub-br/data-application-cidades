"""SFTP of the MCid (ADR-0004): list what is new (`pending`), then download, mask and land each
file in raw with load_id (`_one`).

The DAG builds the hooks (SFTPHook, S3Hook) and this module calls their
methods, so it is tested with in-memory fakes of them. A file whose masking fails is not uploaded: the other files go
on, and the run fails at the end (the `report` task).

A file whose CONTENT cannot be read (a .zip that is not a zip, a text without header nor
positional map...) is `rejected`: it goes to the control with its hash and is not tried again
until the CAIXA sends something else. Same path and mtime: skipped without download; new
mtime but the same hash: still rejected, or a duplicate once those bytes landed through
`files`; a new hash: ingested as any new file.

The same content never lands twice, whatever the format it came in (loose, zip member, gzip,
Access table): each file that would land is checked by its landed (masked) hash against the
masking log, and a repeated one is a `duplicate` that is not masked nor uploaded (`_one`).
"""

from __future__ import annotations

import gzip
import io
import json
import os
import shutil
import stat
import tempfile
import zipfile
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Iterator, Optional

import pyarrow.parquet as pq

from plugins.datalake.keys import LAKE_ROOT, load_id_of, raw_key
from plugins.datalake.masking import (
    ACCESS,
    EXCEL,
    TABULAR,
    NoColumnsError,
    export_access,
    mask_file,
)
from plugins.datalake.tasks import read_rows, rows_key, write_rows

SUPPORTED = TABULAR | EXCEL | ACCESS | {".zip"}
UNSUPPORTED = {".xls"}  # neither the masking nor the conversion reads it (no xlrd)
MAX_DEPTH = 10
INGEST_FIELDS = ["sftp_path", "file_name", "file_size", "file_mtime", "file_hash", "minio_key",
                 "status", "error_message", "started_at", "finished_at"]  # fmt: skip
INGEST_PREFIX = f"{LAKE_ROOT}_controle/ingest_log/"
MASKING_PREFIX = f"{LAKE_ROOT}_controle/masking_log/"
MASKING_FIELDS = ["execution_id", "minio_key", "file_name", "source_hash", "masked_hash",
                  "masked_columns", "registros_total", "registros_alterados", "status"]  # fmt: skip
# Errors that only the CAIXA can fix: a broken or truncated archive, a text without columns.
# Not ValueError as a whole (UnicodeDecodeError, ArrowInvalid... can be our bug) nor
# NotImplementedError (a zip method Python cannot read is our limit): those stay `error`,
# fail the run and are tried again once fixed, as do disk, network and lake errors.
INVALID_CONTENT = (zipfile.BadZipFile, gzip.BadGzipFile, EOFError, NoColumnsError)
GZIP_MAGIC = b"\x1f\x8b"
REJECTED = "rejected"
MOVED = "moved"  # same name, size and mtime as a file already ingested, under another path


def walk(sftp, folder: str, depth: int = 0) -> Iterator[tuple[str, int, int]]:
    """(path, size, mtime) of every file below `folder`, in a stable order.

    Not `SFTPHook.walktree`: it gives only the path, and skipping without download needs
    the size and mtime that the listing already brings.
    """
    for attr in sorted(sftp.list_directory_with_attr(folder), key=lambda a: a.filename):
        path = f"{folder}/{attr.filename}"
        if stat.S_ISDIR(attr.st_mode or 0):
            if depth < MAX_DEPTH:
                yield from walk(sftp, path, depth + 1)
        else:
            yield path, attr.st_size or 0, int(attr.st_mtime or 0)


def mirror(sftp_path: str) -> str:
    """Folder below snh/raw/ that mirrors the server (ADR-0005): /home/fabrica/GEFUS/x -> sftp/fabrica/GEFUS."""
    folder = str(Path(sftp_path).parent).removeprefix("/home/").strip("/")
    return f"sftp/{folder}" if folder else "sftp"


class Control:
    """Ingest and masking control of the SFTP in the lake, one Parquet per row:
    snh/_controle/ingest_log/<run>/ and snh/_controle/masking_log/<run>/ (same columns as the
    old lake._ingest_minio_log and lake._masking_log). The control sits where the work runs:
    in the lake; the `lake` schema of the DW keeps the control of what runs in the database.

    `write=False` is the dry run: it still reads the real control (skips what was landed),
    and records nothing.
    """

    def __init__(self, hook, bucket: str, execution_id: str, write: bool = True):
        self.hook, self.bucket, self.execution_id, self.write = hook, bucket, execution_id, write

    @cached_property
    def _log(self) -> list[dict]:
        # append-only: the old upsert only mattered for error rows, which no read counts
        return read_rows(self.hook, self.bucket, INGEST_PREFIX)

    def ingested(self) -> set:
        """(path, mtime) already landed or refused: skipped without download.

        The legacy ingestion logged ZIP members as `<zip>@<member>` with the ZIP mtime, so
        the part before `@` keys the ZIP itself; size is left out for the same reason.
        """
        return {
            (r["sftp_path"].split("@")[0], int(r["file_mtime"].timestamp()))
            for r in self._log
            if r["file_mtime"] is not None
            and (r["file_hash"] is not None or r["status"] in ("unsupported", MOVED))
        }

    def moved_files(self) -> dict:
        """(file name, size, mtime) of what was ingested (`success` or `duplicate`) -> its paths.

        A file the CAIXA moves to another folder keeps those three, so it is known without a
        download. Rows without mtime (migrated) and ZIP members of the old log are out."""
        known: dict = {}
        for r in self._log:
            if (
                r["status"] in ("success", "duplicate")
                and r["file_mtime"] is not None
                and "@" not in r["sftp_path"]
            ):
                key = (r["file_name"], r["file_size"], int(r["file_mtime"].timestamp()))
                known.setdefault(key, []).append(r["sftp_path"])
        return known

    def landed(self, path: str, mtime: int, size: int) -> Optional[str]:
        """`minio_key` of the newest success of this path with this mtime and size, if any."""
        rows = [
            r
            for r in self._log
            if r["sftp_path"] == path
            and r["status"] == "success"
            and r["minio_key"]
            and r["file_mtime"] is not None
            and int(r["file_mtime"].timestamp()) == mtime
            and r["file_size"] == size
        ]
        oldest = datetime.min.replace(tzinfo=timezone.utc)  # migrated rows may lack finished_at
        return max(rows, key=lambda r: r["finished_at"] or oldest)["minio_key"] if rows else None

    def lost_hashes(self, path: str, in_raw) -> list:
        """Hashes of the successes of this path that no longer stand in the raw (no success row
        with that hash has a key `in_raw` says exists): forcing the path must land them again."""
        landed = {}
        for r in self._log:
            if r["status"] == "success" and r["file_hash"]:
                landed.setdefault(r["file_hash"], []).append(r["minio_key"])
        # a path the CAIXA moved here stands for the origin it was recorded as moved from
        paths = {path} | {
            r["error_message"].removeprefix("mesmo arquivo de ")
            for r in self._log
            if r["sftp_path"] == path and r["status"] == MOVED and r["error_message"]
        }
        mine = {r["file_hash"] for r in self._log if r["sftp_path"] in paths} & landed.keys()
        return sorted(h for h in mine if not any(in_raw(k) for k in landed[h]))

    def landed_in_run(self, path: str, mtime: int) -> bool:
        """Whether this run already recorded a success for the path with this mtime: reads only
        its one object."""
        key = rows_key(INGEST_PREFIX, self.execution_id, path)
        if not self.hook.check_for_key(key, self.bucket):
            return False
        body = self.hook.get_key(key, self.bucket).get()["Body"].read()
        rows = pq.read_table(io.BytesIO(body), use_threads=False).to_pylist()
        return any(
            r["status"] == "success"
            and r["file_mtime"] is not None
            and int(r["file_mtime"].timestamp()) == mtime
            for r in rows
        )

    def hashes(self) -> set:
        """Hashes of content already landed: the same bytes again are a duplicate."""
        return {
            r["file_hash"]
            for r in self._log
            if r["file_hash"] is not None and r["status"] != REJECTED
        }

    @cached_property
    def _masking(self) -> list[dict]:
        return read_rows(self.hook, self.bucket, MASKING_PREFIX)

    def landed_files(self) -> dict:
        """`landed_id` -> raw keys of every file ever landed in a `load_id=` key (immutable ones;
        the flat legacy keys do not count): the content that is in the raw, whatever the format
        it came in (loose, zip member, gzip, Access table)."""
        out: dict = {}
        for r in self._masking:
            if r["masked_hash"] and load_id_of(r["minio_key"]):
                out.setdefault(landed_id(r["minio_key"], r["masked_hash"]), []).append(
                    r["minio_key"]
                )
        return out

    def rejected_hashes(self) -> set:
        """Hashes of content refused as invalid: the same bytes again stay refused."""
        return {r["file_hash"] for r in self._log if r["status"] == REJECTED and r["file_hash"]}

    def ingest(self, path, key, size, mtime, file_hash, status, error=None) -> None:
        if not self.write:
            return
        now = datetime.now(timezone.utc)
        row = (path, Path(path).name, size, datetime.fromtimestamp(mtime, timezone.utc),
               file_hash, key, status, error, now, now)  # fmt: skip
        record = dict(zip(INGEST_FIELDS, row))
        write_rows(self.hook, self.bucket, INGEST_PREFIX, self.execution_id, path, [record])
        if "_log" in self.__dict__:  # the same Control serves every login: keep it current
            self._log.append(record)

    def mask(self, key: str, rec: dict, source_hash: str, landed_hash: str) -> None:
        """Written BEFORE the upload: no object reaches raw without a masking record."""
        if not self.write:
            return
        row = (self.execution_id, key, Path(key).name, source_hash, landed_hash,
               json.dumps(rec["masked_columns"]), rec["registros_total"],
               rec["registros_alterados"], rec["status"])  # fmt: skip
        write_rows(self.hook, self.bucket, MASKING_PREFIX, self.execution_id, key,
                   [dict(zip(MASKING_FIELDS, row))])  # fmt: skip


def fresh_tmpdir(base: Optional[str], name: str) -> str:
    """<base>/<name>, emptied: what a killed worker left behind does not fill the volume for the
    next run. Only safe for a DAG with max_active_runs=1 that alone uses this folder."""
    path = os.path.join(base or tempfile.gettempdir(), name)
    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)
    return path


def _is_gzip(path: str) -> bool:
    with open(path, "rb") as f:
        return f.read(2) == GZIP_MAGIC


def _discard(path: str) -> None:
    """Frees disk as soon as a temporary file is no longer needed: the CadÚnico arrives with
    tens of GB, and the worker disk ran out holding the zip, its members and the masked copies."""
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def _land(
    local: str, name: str, folder: str, load: str, workdir: str
) -> list[tuple[str, str, dict]]:
    """(raw key, local file to upload, masking record) of one delivered file.

    `local` is consumed: the caller has already hashed it, so it is removed once something
    else stands for it (the zip members, the Access tables, the masked copy).
    """
    ext = Path(name).suffix.lower()
    if ext == ".zip" and _is_gzip(local):
        # the ANDAMENTO_OBRA_*.TXT.zip of GEFUS/ANTERIORES are gzip named .zip: X.TXT.zip
        # lands as X.TXT, like the plain .TXT of the same series
        plain = os.path.join(workdir, Path(name).stem)
        with gzip.open(local, "rb") as src, open(plain, "wb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        _discard(local)
        return _land(plain, Path(name).stem, folder, load, workdir)
    if ext == ".zip":
        with zipfile.ZipFile(local) as archive:
            members = [  # an empty member (a 0-byte .xlsx in FDS/Legislacao.zip) is skipped
                i.filename
                for i in sorted(archive.infolist(), key=lambda i: i.filename)
                if i.file_size
                and not i.is_dir()
                and Path(i.filename).suffix.lower() in SUPPORTED - {".zip"}
            ]
            inner = [(m, archive.extract(m, os.path.join(workdir, "zip"))) for m in members]
        _discard(local)
        out = []
        for member, path in inner:
            out += _land(path, f"{name}/{member}", folder, load, workdir)
        return out
    if ext in ACCESS:
        tables = export_access(local, workdir)
        _discard(local)
        return [
            (raw_key(folder, f"{name}/{table}.csv", load), path, rec) for table, path, rec in tables
        ]
    key = raw_key(folder, name, load)
    path, rec = mask_file(local, key)
    if path != local:  # masked: the copy stands for the original; no PII: the original goes up
        _discard(local)
    return [(key, path, rec)]


def landed_id(key: str, landed_hash: str) -> str:
    """What the same content is compared by: the hash of the landed file and its file name (the last
    part of the key: no folder, no zip name), so `X_SUBSTITUIDO.zip/X.TXT` still matches `X.zip/X.TXT`
    but a delivery with another name never does, even if it ends up equal after the masking."""
    return f"{landed_hash}:{Path(key).name}"


def _split_fresh(landed, md5, landed_hashes, exists, result):
    """(new files, with their `landed_id`) of what `_land` returned; the repeated ones are dropped
    (their key goes to `result["members"]`)."""
    fresh, here = [], set()
    for key, file, rec in landed:
        lid = landed_id(key, md5(file))
        if lid in here or any(exists is None or exists(k) for k in landed_hashes.get(lid, ())):
            result["members"].append(key)
            _discard(file)
            continue
        here.add(lid)
        fresh.append((key, file, rec, lid))
    return fresh


def _reject(control, result, entry, file_hash, message) -> None:
    path, size, mtime = entry
    result["rejected"].append(f"{path} (md5 {file_hash}): {message}"[:500])
    control.ingest(path, None, size, mtime, file_hash, REJECTED, message[:500])


def _one(
    sftp, upload, control, load, md5, tmpdir, entry, known_hashes, result, root="", rejected=None,
    landed_hashes=None, exists=None,
) -> None:  # fmt: skip
    """Download, mask and land one delivered file; a failure is collected, never raised.

    Two barriers against the same content landing twice: the hash of the delivered file
    (`known_hashes`; a repeat goes to `result["duplicates"]`), and the hash and name of each file
    that would land (`landed_hashes`, `landed_id` -> raw keys), whatever the format it came in: a
    member of two different zips, or a loose .TXT and the same .TXT inside a zip. The masking
    runs before (the hash is of the landed file); a repeated one only skips the masking record and
    the upload, and goes to `result["members"]` with the key it would have. When every file of
    the delivery is repeated the delivery is a `duplicate` in the control. A key only counts while
    `exists` says it is still in the raw (a file the raw lost lands again).

    Nothing of one file may escape: an exception here would drop the whole login in the DAG,
    so the failure goes to `result` and the control instead.
    """
    path, size, mtime = entry
    rejected = set() if rejected is None else rejected
    landed_hashes = {} if landed_hashes is None else landed_hashes
    try:  # the workdir too: a full disk fails this file, not the login
        with tempfile.TemporaryDirectory(dir=tmpdir) as workdir:
            local = os.path.join(workdir, Path(path).name)
            sftp.retrieve_file(path.removeprefix(root), local)  # the server path
            file_hash = md5(local)
            # landed first: bytes refused once and then forced through `files` are in the lake
            if file_hash in known_hashes:  # moved or re-sent without change
                result["duplicates"].append(path)
                control.ingest(path, None, size, mtime, file_hash, "duplicate")
                return
            if file_hash in rejected:  # re-sent, but the same bytes that were refused
                _reject(control, result, entry, file_hash, "reenviado sem correção")
                return
            try:
                landed = _land(local, Path(path).name, mirror(path), load, workdir)
            except INVALID_CONTENT as error:
                _reject(control, result, entry, file_hash, f"{type(error).__name__}: {error}")
                rejected.add(file_hash)
                return
            fresh = _split_fresh(landed, md5, landed_hashes, exists, result)
            if landed and not fresh:  # every file of it is in the raw already
                control.ingest(path, None, size, mtime, file_hash, "duplicate")
                return
            landed = []
            for key, file, rec, lid in fresh:
                control.mask(key, rec, file_hash, lid.split(":")[0])
                upload(file, key)
                landed_hashes.setdefault(lid, []).append(key)
                landed.append((key, file, rec))
            first = landed[0][0] if landed else None
            control.ingest(path, first, size, mtime, file_hash, "success")
            known_hashes.add(file_hash)
            result["keys"] += [key for key, _, _ in landed]
    except Exception as error:  # noqa: BLE001 — the run fails at the end, in `report`
        result["errors"].append(f"{path}: {type(error).__name__}: {error}"[:500])
        try:  # an error row is not counted by ingested(): losing one changes nothing
            control.ingest(path, None, size, mtime, None, "error", str(error)[:500])
        except Exception:  # noqa: BLE001
            pass


def _moved(control, result, ingested, path, size, mtime, present, folders) -> bool:
    """Whether the CAIXA moved an ingested file here: counted in `moved`, recorded, not downloaded.

    Moving takes the file out of its origin: if any old path is still listed (a copy), or lies
    outside the folders listed now (we cannot tell), it goes on to the download and the hash
    barrier decides."""
    old = [p for p in ingested.get((Path(path).name, size, mtime), ()) if p != path]
    here = tuple(f + "/" for f in folders)
    if not old or any(p in present or not p.startswith(here) for p in old):
        return False
    result["moved"].append(f"{path} (de {old[0]})")
    try:  # a failed row is not counted by ingested(): checked again tomorrow, nothing lost
        control.ingest(path, None, size, mtime, None, MOVED, f"mesmo arquivo de {old[0]}")
    except Exception as error:  # noqa: BLE001 — it would drop the login
        result["errors"].append(f"{path}: {type(error).__name__}: {error}"[:500])
    return True


def pending(  # noqa: C901 - one check after the other, one pass over the listing
    sftp,
    control: Control,
    folders: tuple = (),
    files: tuple = (),
    limit: int = 0,
    root: str = "",
    redownload: bool = False,
) -> tuple[list[tuple[str, int, int]], dict]:
    """The new files of the monitored folders as (path, size, mtime), and the listing warnings.

    `files` (full SFTP paths) forces just those, even if already landed: no skip by path/mtime.
    `root`: for a login jailed (chroot) in a folder, where its `/` sits. `folders`, `files`,
    the lake keys and the control tables use the canonical path (root + server path); only
    the listing goes to the server without `root`.
    A file with the name, size and mtime of one already ingested under another path (moved by the
    CAIXA) is not downloaded: it goes to "moved" and gets a `moved` row, so the next run skips it
    by path. `redownload` turns that off.
    Returns (entries, {"keys", "errors", "unsupported", "duplicates", "rejected", "moved"}): only
    `errors`, `unsupported` and `moved` are filled here; `_one` fills the rest for each entry.
    """
    wanted, missing = frozenset(files), set(files)
    seen = set() if wanted else control.ingested()  # forced files skip every check
    if wanted:  # only the folders that hold a forced file
        folders = tuple(f for f in folders if any(w.startswith(f + "/") for w in wanted))
    result = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}
    result["moved"], result["members"] = [], []
    listing = []
    for folder in folders:  # every folder first: a move is only a move if the origin is gone
        try:  # listing first: a vanished folder must not stop the others
            listing += [
                (root + p, s, m) for p, s, m in walk(sftp, folder.removeprefix(root) or "/")
            ]
        # any error, not only OSError: a dropped session is paramiko's SSHException
        except Exception as error:  # noqa: BLE001
            reason = f"{type(error).__name__}: {error}"
            result["errors"].append(f"{folder}: pasta inexistente ou sem acesso ({reason})"[:500])
    present = {p for p, _, _ in listing}
    # no move for forced files, with `redownload`, nor when a folder could not be listed (its
    # files would look gone)
    ingested = {} if wanted or redownload or result["errors"] else control.moved_files()
    entries = []
    for path, size, mtime in listing:
        ext = Path(path).suffix.lower()
        if wanted and path not in wanted:
            continue
        missing.discard(path)
        if (path, mtime) in seen or ext not in SUPPORTED | UNSUPPORTED:
            continue
        if _moved(control, result, ingested, path, size, mtime, present, folders):
            continue
        if ext in UNSUPPORTED:
            result["unsupported"].append(path)
            try:  # not recorded: listed again tomorrow, nothing lost
                control.ingest(path, None, size, mtime, None, "unsupported")
            except Exception as error:  # noqa: BLE001 — it would drop the login
                result["errors"].append(f"{path}: {type(error).__name__}: {error}"[:500])
            continue
        if limit and len(entries) >= limit:
            return entries, result
        entries.append((path, size, mtime))
    result["errors"] += [
        f"{path}: não encontrado nas pastas monitoradas" for path in sorted(missing)
    ]
    return entries, result

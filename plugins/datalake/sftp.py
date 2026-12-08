"""`extract` of the SFTP of the MCid (ADR-0004): download, mask, land in raw with load_id.

The DAG builds the hooks (SFTPHook, S3Hook) and this module calls their
methods, so it is tested with in-memory fakes of them. A file whose masking fails is not uploaded: the other files go
on, and the run fails at the end (the `report` task).

A file whose CONTENT cannot be read (a .zip that is not a zip, a text without header nor
positional map...) is `rejected`: it goes to the control with its hash and is not tried again
until the CAIXA sends something else. Same path and mtime: skipped without download; new
mtime but the same hash: still rejected, or a duplicate once those bytes landed through
`files`; a new hash: ingested as any new file.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import shutil
import stat
import tempfile
import time
import zipfile
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import Callable, Iterator, Optional

from plugins.datalake.keys import LAKE_ROOT, raw_key
from plugins.datalake.masking import (
    ACCESS,
    EXCEL,
    TABULAR,
    NoColumnsError,
    export_access,
    mask_file,
)
from plugins.datalake.tasks import read_rows, write_rows
from plugins.datalake.watch import stage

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
# Download in windows: paramiko's `get` prefetches the whole file and keeps in memory what
# was not written yet; the 11 GB CadÚnico zip got the worker pod killed with no error.
DOWNLOAD_WINDOW = 64 * 1024 * 1024
DOWNLOAD_CHUNK = 32 * 1024  # the largest read most SFTP servers answer


def _peak_memory_gb() -> float:
    try:
        import resource  # not on Windows
    except ImportError:
        return 0.0
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024**2  # KB on Linux


def download(sftp, remote: str, local: str) -> None:
    """Copies `remote` to `local` with memory bounded by DOWNLOAD_WINDOW.

    Each window is one `readv`: its reads go out together (the throughput of the prefetch)
    and its data is written before the next window is asked for.
    """
    started = time.monotonic()
    with sftp.get_managed_conn() as conn:  # the session of the login, already open
        with conn.open(remote, "rb") as src, open(local, "wb") as dst:
            size = src.stat().st_size
            logging.info("baixando %s (%.2f GB)", remote, size / 1024**3)
            for start in range(0, size, DOWNLOAD_WINDOW):
                end = min(start + DOWNLOAD_WINDOW, size)
                chunks = [
                    (o, min(DOWNLOAD_CHUNK, end - o)) for o in range(start, end, DOWNLOAD_CHUNK)
                ]
                for data in src.readv(chunks):
                    dst.write(data)
    logging.info(
        "baixado %s em %ds; pico de memória do processo: %.2f GB",
        remote,
        time.monotonic() - started,
        _peak_memory_gb(),
    )


REJECTED = "rejected"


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
    old lake._ingest_minio_log and lake._masking_log; the hmg database cannot create `lake`).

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
            and (r["file_hash"] is not None or r["status"] == "unsupported")
        }

    def hashes(self) -> set:
        """Hashes of content already landed: the same bytes again are a duplicate."""
        return {
            r["file_hash"]
            for r in self._log
            if r["file_hash"] is not None and r["status"] != REJECTED
        }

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


def _reject(control, result, entry, file_hash, message) -> None:
    path, size, mtime = entry
    result["rejected"].append(f"{path} (md5 {file_hash}): {message}"[:500])
    control.ingest(path, None, size, mtime, file_hash, REJECTED, message[:500])


def _one(
    sftp, upload, control, load, md5, tmpdir, entry, known_hashes, result, root="", rejected=None
) -> None:
    """Download, mask and land one delivered file; a failure is collected, never raised.

    Nothing of one file may escape: an exception here drops the whole login in the DAG, and
    a retry would skip what this login already landed, so `transform` never sees its keys.
    """
    path, size, mtime = entry
    rejected = set() if rejected is None else rejected
    try:  # the workdir too: a full disk fails this file, not the login
        with tempfile.TemporaryDirectory(dir=tmpdir) as workdir:
            local = os.path.join(workdir, Path(path).name)
            stage(f"download de {path}")
            download(sftp, path.removeprefix(root), local)  # the server path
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
                stage(f"extração e mascaração de {path}")
                landed = _land(local, Path(path).name, mirror(path), load, workdir)
            except INVALID_CONTENT as error:
                _reject(control, result, entry, file_hash, f"{type(error).__name__}: {error}")
                rejected.add(file_hash)
                return
            for key, file, rec in landed:
                stage(f"upload de {key}")
                control.mask(key, rec, file_hash, md5(file))
                upload(file, key)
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


def extract(
    sftp,
    upload: Callable[[str, str], None],
    control: Control,
    load: str,
    md5: Callable[[str], str],
    tmpdir: Optional[str] = None,
    limit: int = 0,
    folders: tuple = (),
    files: tuple = (),
    root: str = "",
) -> dict:
    """Lands every new file of the monitored folders in snh/raw/sftp/.../load_id=<load>/.

    `files` (full SFTP paths) forces just those, even if already landed: no skip by
    path/mtime nor by hash.
    `root`: for a login jailed (chroot) in a folder, where its `/` sits. `folders`, `files`,
    the lake keys and the control tables use the canonical path (root + server path); only
    the listing and the download go to the server without `root`.
    Returns {"keys": landed raw keys, "errors": [...], "unsupported": [...],
    "duplicates": [...], "rejected": [...]}; only keys travel between tasks, never content.
    """
    wanted, missing = frozenset(files), set(files)
    # forced files skip every check, the refusal included: after a fix on our side (e.g. a
    # positional map for a text without header) the same bytes can be ingested again
    seen, known_hashes, rejected = (
        (set(), set(), set())
        if wanted
        else (control.ingested(), control.hashes(), control.rejected_hashes())
    )
    if wanted:  # only the folders that hold a forced file
        folders = tuple(f for f in folders if any(w.startswith(f + "/") for w in wanted))
    result = {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}
    done = 0
    for folder in folders:
        try:  # listing first: a vanished folder must not stop the others
            listed = [(root + p, s, m) for p, s, m in walk(sftp, folder.removeprefix(root) or "/")]
        # any error, not only OSError: a dropped session is paramiko's SSHException, and out of
        # `extract` it would drop the login with what the earlier folders already landed
        except Exception as error:  # noqa: BLE001
            reason = f"{type(error).__name__}: {error}"
            result["errors"].append(f"{folder}: pasta inexistente ou sem acesso ({reason})"[:500])
            continue
        for path, size, mtime in listed:
            ext = Path(path).suffix.lower()
            if wanted and path not in wanted:
                continue
            missing.discard(path)
            if (path, mtime) in seen or ext not in SUPPORTED | UNSUPPORTED:
                continue
            if ext in UNSUPPORTED:
                result["unsupported"].append(path)
                try:  # not recorded: listed again tomorrow, nothing lost
                    control.ingest(path, None, size, mtime, None, "unsupported")
                except Exception as error:  # noqa: BLE001 — out of `_one`, it would drop the login
                    result["errors"].append(f"{path}: {type(error).__name__}: {error}"[:500])
                continue
            if limit and done >= limit:
                return result
            done += 1
            _one(
                sftp,
                upload,
                control,
                load,
                md5,
                tmpdir,
                (path, size, mtime),
                known_hashes,
                result,
                root,
                rejected,
            )
    result["errors"] += [
        f"{path}: não encontrado nas pastas monitoradas" for path in sorted(missing)
    ]
    return result

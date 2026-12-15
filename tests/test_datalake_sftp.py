"""The new SFTP ingestion (plugins/datalake): pending, _one, transform and report, with fakes."""

import io
import re
import stat
import zipfile
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from plugins.datalake import contract
from tests.conftest import fresh_import

LOAD = "20261111T050000Z"
CPF = "52998224725"


class FakeSftp:
    def __init__(self, files: dict):
        self.files, self.downloads = files, []

    def list_directory_with_attr(self, folder):
        names = {
            p[len(folder) + 1 :].split("/")[0] for p in self.files if p.startswith(folder + "/")
        }
        out = []
        for name in names:
            path = f"{folder}/{name}"
            if path in self.files:
                out.append(
                    SimpleNamespace(
                        filename=name,
                        st_mode=stat.S_IFREG,
                        st_size=len(self.files[path]),
                        st_mtime=100,
                    )
                )
            else:
                out.append(
                    SimpleNamespace(filename=name, st_mode=stat.S_IFDIR, st_size=0, st_mtime=0)
                )
        return out

    def retrieve_file(self, path, local):
        self.downloads.append(path)
        with open(local, "wb") as f:
            f.write(self.files[path])


class FakeControl:
    def __init__(self, events, seen=(), hashes=(), rejected=()):
        self.events, self.seen, self.known = events, set(seen), set(hashes)
        self.refused = set(rejected)
        self.rows, self.hashed, self.masked = [], [], []

    def ingested(self):
        return self.seen

    def hashes(self):
        return self.known

    def rejected_hashes(self):
        return self.refused

    def moved_files(self):
        return {}

    def ingest(self, path, key, size, mtime, file_hash, status, error=None):
        self.rows.append((path, key, status))
        self.hashed.append((path, file_hash, status))

    def mask(self, key, rec, source_hash, landed_hash):
        self.masked.append(landed_hash)
        self.events.append(("mask", key, rec["status"]))


@pytest.fixture
def sftp_mod(monkeypatch):
    return fresh_import(
        monkeypatch, "plugins.datalake.sftp", "plugins", "mascaramento", MASKING_HMAC_SECRET="s"
    )


def extract(
    mod, sftp, upload, control, load, md5, tmpdir=None, limit=0, folders=(), files=(), root="",
    redownload=False, known_landed=None,
):  # fmt: skip
    """`pending` and then `_one` for each entry: what list_files and ingest do, in one process."""
    entries, result = mod.pending(sftp, control, folders, files, limit, root, redownload)
    known, rejected = (
        (set(), set()) if redownload else (control.hashes(), control.rejected_hashes())
    )
    for entry in entries:
        mod._one(
            sftp,
            upload,
            control,
            load,
            md5,
            tmpdir,
            entry,
            known,
            result,
            root,
            rejected,
            known_landed,
        )
    return result


def run(mod, files, force=(), redownload=False, known_landed=None, **control):
    from scripts.lake_utils import md5_file

    events, landed = [], {}

    def upload(path, key):
        events.append(("upload", key))
        with open(path, "rb") as f:
            landed[key] = f.read()

    ctl = FakeControl(events, **control)
    sftp = FakeSftp(files)
    result = extract(
        mod, sftp, upload, ctl, LOAD, md5_file, folders=("/home/fabrica/GEFUS",), files=force,
        redownload=redownload, known_landed=known_landed,
    )  # fmt: skip
    return result, landed, events, ctl, sftp


def test_masks_before_upload_and_the_original_never_lands(sftp_mod):
    csv = f"CPF;NOME\n{CPF};Ana\n".encode()
    result, landed, events, ctl, _ = run(sftp_mod, {"/home/fabrica/GEFUS/X.csv": csv})
    key = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/X.csv"
    assert result["keys"] == [key] and not result["errors"]
    assert events == [("mask", key, "masked"), ("upload", key)]
    assert CPF.encode() not in landed[key]
    assert ctl.rows == [("/home/fabrica/GEFUS/X.csv", key, "success")]


def test_a_file_that_cannot_be_masked_does_not_land_and_is_rejected_with_its_hash(sftp_mod):
    import hashlib

    content = b"sem colunas\n"
    result, landed, _, ctl, _ = run(sftp_mod, {"/home/fabrica/GEFUS/X.txt": content})
    assert not landed and not result["errors"]
    [refused] = result["rejected"]
    assert "header" in refused and hashlib.md5(content).hexdigest() in refused
    assert ctl.hashed == [
        ("/home/fabrica/GEFUS/X.txt", hashlib.md5(content).hexdigest(), "rejected")
    ]


def test_xls_seen_and_duplicates_are_not_landed(sftp_mod):
    files = {
        "/home/fabrica/GEFUS/velho.xls": b"x",
        "/home/fabrica/GEFUS/visto.csv": b"A\n1\n",
        "/home/fabrica/GEFUS/copia.csv": b"A\n2\n",
    }
    import hashlib

    dup = hashlib.md5(b"A\n2\n").hexdigest()
    result, landed, _, _, sftp = run(
        sftp_mod, files, seen={("/home/fabrica/GEFUS/visto.csv", 100)}, hashes={dup}
    )
    assert not landed
    assert result["unsupported"] == ["/home/fabrica/GEFUS/velho.xls"]
    assert result["duplicates"] == ["/home/fabrica/GEFUS/copia.csv"]
    assert sftp.downloads == ["/home/fabrica/GEFUS/copia.csv"]  # .xls and seen: no download


def test_files_forces_only_those_even_if_already_landed(sftp_mod):
    import hashlib

    seen = "/home/fabrica/GEFUS/visto.csv"
    files = {seen: b"A;B\n1;2\n", "/home/fabrica/GEFUS/outro.csv": b"A;B\n3;4\n"}
    result, landed, _, _, sftp = run(
        sftp_mod,
        files,
        force=(seen, "/home/fabrica/GEFUS/nao_existe.csv"),
        redownload=True,
        seen={(seen, 100)},
        hashes={hashlib.md5(files[seen]).hexdigest()},
    )
    assert sftp.downloads == [seen]
    assert list(landed) == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/visto.csv"]
    assert result["errors"] == [
        "/home/fabrica/GEFUS/nao_existe.csv: não encontrado nas pastas monitoradas"
    ]


def test_files_without_redownload_sends_a_known_file_out_as_a_duplicate(sftp_mod):
    import hashlib

    seen = "/home/fabrica/GEFUS/visto.csv"
    files = {seen: b"A;B\n1;2\n"}
    known = {hashlib.md5(files[seen]).hexdigest()}
    result, landed, _, ctl, _ = run(sftp_mod, files, force=(seen,), hashes=known)
    assert result["duplicates"] == [seen] and not landed and not result["keys"]
    result, landed, _, _, _ = run(sftp_mod, files, force=(seen,), redownload=True, hashes=known)
    assert result["keys"] and landed


def _zip(**members) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, content in members.items():
            z.writestr(name, content)
    return buf.getvalue()


A, B = b"A;B\n1;2\n", b"A;B\n3;4\n"
G = "/home/fabrica/GEFUS/"


def test_two_different_zips_with_the_same_member_land_it_once(sftp_mod):
    files = {
        G + "a.zip": _zip(**{"x.csv": A, "nota.csv": b"X;Y\n1;1\n"}),
        G + "b.zip": _zip(**{"x.csv": A, "nota.csv": b"X;Y\n2;2\n"}),
    }
    result, landed, events, ctl, _ = run(sftp_mod, files, known_landed={})
    base = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}"
    assert f"{base}/a.zip/x.csv" in landed and f"{base}/b.zip/x.csv" not in landed
    assert f"{base}/b.zip/nota.csv" in landed  # the member that differs still lands
    assert result["members"] == [f"{base}/b.zip/x.csv"] and len(ctl.masked) == 3


def test_a_loose_file_and_the_same_file_in_a_zip_land_once(sftp_mod):
    files = {G + "a.csv": A, G + "b.zip": _zip(**{"a.csv": A})}
    result, landed, _, ctl, _ = run(sftp_mod, files, known_landed={})
    assert list(landed) == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/a.csv"]
    assert len(result["members"]) == 1 and ctl.rows[-1][2] == "duplicate"


def test_a_zip_with_a_new_member_and_a_repeated_one_lands_only_the_new(sftp_mod):
    files = {G + "a.csv": A, G + "b.zip": _zip(**{"a.csv": A, "n.csv": B})}
    result, landed, _, ctl, _ = run(sftp_mod, files, known_landed={})
    base = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}"
    assert sorted(landed) == [f"{base}/a.csv", f"{base}/b.zip/n.csv"]
    assert result["members"] == [f"{base}/b.zip/a.csv"]
    assert ctl.rows[-1] == (G + "b.zip", f"{base}/b.zip/n.csv", "success")


def test_the_same_content_with_another_file_name_lands_both(sftp_mod):
    files = {G + "a.zip": _zip(**{"a.csv": A}), G + "b.zip": _zip(**{"b.csv": A})}
    result, landed, _, _, _ = run(sftp_mod, files, known_landed={})
    assert len(landed) == 2 and result["members"] == []


def test_a_hash_whose_raw_key_is_gone_lands_again_and_redownload_ignores_them(sftp_mod):
    import hashlib

    known = {f"{hashlib.md5(A).hexdigest()}:a.csv": ["snh/raw/velha"]}
    _, landed, _, _, _ = run(sftp_mod, {G + "a.csv": A}, known_landed=dict(known))
    assert not landed  # no `exists`: the hash stands
    _, landed, _, _, _ = run(
        sftp_mod, {G + "a.csv": A}, known_landed={}
    )  # redownload: the DAG sends none
    assert landed


def test_the_masking_log_gives_the_landed_ids_of_the_load_id_keys_only(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    rec = {"masked_columns": [], "registros_total": 1, "registros_alterados": 0, "status": "masked"}
    k1 = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/k1.csv"
    k2 = "snh/raw/sftp/fabrica/GEFUS/k2.csv"  # flat legacy key: it can be rewritten, it does not count
    sftp_mod.Control(s3, "bucket", "run1").mask(k1, rec, "src", "h1")
    sftp_mod.Control(s3, "bucket", "run2").mask(k2, rec, "src", "h2")
    assert sftp_mod.Control(s3, "bucket", "run2").landed_files() == {"h1:k1.csv": [k1]}


def _moved_world(sftp_mod, size_delta=0):
    """A control that already ingested ANTERIORES/m.csv; the CAIXA now lists it in GEFUS/."""
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    old = "/home/fabrica/GEFUS/ANTERIORES/m.csv"
    sftp_mod.Control(s3, "bucket", "run0").ingest(
        old, "snh/raw/x", len(A) + size_delta, 100, "hm", "success"
    )
    return s3, old


def _again(sftp_mod, s3, run, redownload=False, files=None):
    from scripts.lake_utils import md5_file

    sftp = FakeSftp(files or {"/home/fabrica/GEFUS/m.csv": A})
    ctl = sftp_mod.Control(s3, "bucket", run)
    result = extract(
        sftp_mod, sftp, lambda f, k: None, ctl, LOAD, md5_file,
        folders=("/home/fabrica/GEFUS",), redownload=redownload,
    )  # fmt: skip
    return result, sftp


def test_a_file_moved_to_another_folder_is_not_downloaded_and_the_next_run_skips_it(sftp_mod):
    s3, old = _moved_world(sftp_mod)
    result, sftp = _again(sftp_mod, s3, "run1")
    assert sftp.downloads == [] and not result["keys"]
    assert result["moved"] == [f"/home/fabrica/GEFUS/m.csv (de {old})"]
    rows = sftp_mod.Control(s3, "bucket", "run2")
    assert ("/home/fabrica/GEFUS/m.csv", 100) in rows.ingested()  # `moved` counts as ingested
    result, sftp = _again(sftp_mod, s3, "run2")
    assert sftp.downloads == [] and result["moved"] == []  # skipped by path now


def test_a_copy_whose_origin_is_still_listed_is_downloaded_not_moved(sftp_mod):
    s3, old = _moved_world(sftp_mod)
    files = {"/home/fabrica/GEFUS/m.csv": A, old: A}  # the origin stays: it is a copy
    result, sftp = _again(sftp_mod, s3, "run1", files=files)
    assert "/home/fabrica/GEFUS/m.csv" in sftp.downloads and result["moved"] == []


def test_a_forced_moved_file_is_downloaded_and_the_hash_barrier_decides(sftp_mod):
    from scripts.lake_utils import md5_file

    s3, _ = _moved_world(sftp_mod)
    sftp = FakeSftp({"/home/fabrica/GEFUS/m.csv": A})
    ctl = sftp_mod.Control(s3, "bucket", "run1")
    result = extract(
        sftp_mod, sftp, lambda f, k: None, ctl, LOAD, md5_file,
        folders=("/home/fabrica/GEFUS",), files=("/home/fabrica/GEFUS/m.csv",),
    )  # fmt: skip
    assert sftp.downloads == ["/home/fabrica/GEFUS/m.csv"] and result["moved"] == []
    assert result["keys"]  # the origin hash is not A's: the barrier lets it land


def test_same_name_and_mtime_with_another_size_is_downloaded(sftp_mod):
    s3, _ = _moved_world(sftp_mod, size_delta=1)
    result, sftp = _again(sftp_mod, s3, "run1")
    assert sftp.downloads == ["/home/fabrica/GEFUS/m.csv"] and result["moved"] == []


def test_redownload_downloads_a_moved_file_and_the_listing_names_it(sftp_mod):
    s3, _ = _moved_world(sftp_mod)
    result, sftp = _again(sftp_mod, s3, "run1", redownload=True)
    assert sftp.downloads == ["/home/fabrica/GEFUS/m.csv"] and result["moved"] == []
    body, _, _ = __import__("plugins.datalake.tasks", fromlist=["x"]).summary(
        {"keys": [], "moved": ["/p (de /q)"]}, []
    )
    assert "Já ingeridos em outra pasta (sem download): 1" in body


def test_extract_load_with_the_real_one_lands_the_new_member_and_lists_the_repeated(
    dag, monkeypatch
):
    import hashlib

    from plugins.datalake import sftp as sftp_plugin

    old, new = b"A;B\n1;2\n", b"A;B\n3;4\n"
    base = "snh/raw/sftp/fabrica/GEFUS/load_id=20261201T000000Z/z.zip"
    uploaded, rows = [], []

    def fake_land(local, name, folder, load, workdir):
        out = []
        for member, content in (("old.csv", old), ("new.csv", new)):
            path = f"{workdir}/{member}"
            Path(path).write_bytes(content)
            out.append((f"{base}/{member}", path, {"status": "masked"}))
        return out

    class Sftp(dag.mod.SFTPHook):
        def retrieve_file(self, path, local):
            Path(local).write_bytes(b"zip bytes")

    class Ctl:
        def __init__(self, *args, **kwargs):
            pass

        def landed_in_run(self, path, mtime):
            return False

        def ingest(self, *row):
            rows.append(row)

        def mask(self, key, rec, source_hash, landed_hash):
            pass

    lake = SimpleNamespace(
        hook=SimpleNamespace(check_for_key=lambda k, b: True),
        bucket="b",
        upload_arquivo=lambda f, k: uploaded.append(k),
    )
    monkeypatch.setattr(sftp_plugin, "_land", fake_land)
    dag.mod._one = sftp_plugin._one
    dag.mod.SFTPHook, dag.mod.Control, dag.mod._lake = Sftp, Ctl, lambda dry: lake
    known = {f"{hashlib.md5(old).hexdigest()}:old.csv": ["snh/raw/earlier/old.csv"]}
    dag.pulled = {("list_files", "known"): {"hashes": [], "rejected": [], "landed": known}}
    out = task_of(dag, "extract_load")(entry())
    assert uploaded == [f"{base}/new.csv"] and out["members"] == [f"{base}/old.csv"]
    assert out["keys"] == [f"{base}/new.csv"] and not out["errors"]
    assert list(out["landed"]) == [f"{hashlib.md5(new).hexdigest()}:new.csv"]
    assert rows[-1][5] == "success"


def test_files_does_not_open_the_gate_once_every_forced_file_is_found(sftp_mod):
    # o forçado vem antes na listagem: achado ele, os outros arquivos continuam de fora
    files = {"/home/fabrica/GEFUS/a.csv": b"A;B\n1;2\n", "/home/fabrica/GEFUS/b.csv": b"A;B\n3;4\n"}
    result, landed, _, _, sftp = run(sftp_mod, files, force=("/home/fabrica/GEFUS/a.csv",))
    assert sftp.downloads == ["/home/fabrica/GEFUS/a.csv"]
    assert list(landed) == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/a.csv"]
    assert not result["errors"]


def test_zip_members_land_masked_below_the_zip(sftp_mod):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("dentro/A.csv", f"CPF;NOME\n{CPF};Ana\n")
        z.writestr("leia.pdf", b"%PDF")
    result, landed, _, _, _ = run(sftp_mod, {"/home/fabrica/GEFUS/P.zip": buf.getvalue()})
    key = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/P.zip/dentro/A.csv"
    assert result["keys"] == [key] and CPF.encode() not in landed[key]


def test_a_missing_folder_is_an_error_and_the_others_go_on(sftp_mod):
    from scripts.lake_utils import md5_file

    sftp = FakeSftp({"/home/fabrica/GEFUS/X.csv": b"A;B\n1;2\n"})
    real = sftp.list_directory_with_attr

    def listing(folder):
        if folder == "/home/sumiu":
            raise FileNotFoundError(2, "No such file")
        return real(folder)

    sftp.list_directory_with_attr = listing
    ctl = FakeControl([])
    folders = ("/home/sumiu", "/home/fabrica/GEFUS")
    result = extract(sftp_mod, sftp, lambda f, k: None, ctl, LOAD, md5_file, folders=folders)
    [error] = result["errors"]
    assert error.startswith("/home/sumiu: pasta inexistente")
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/X.csv"]


def test_a_dropped_session_while_listing_keeps_what_landed(sftp_mod):
    """Sessão SSH que cai vira SSHException no paramiko, que não é OSError: escapando do
    `pending`, a listagem das outras pastas se perderia e o login inteiro cairia."""
    import paramiko
    from scripts.lake_utils import md5_file

    sftp = FakeSftp(
        {
            "/home/fabrica/Analise_SNH/a.csv": b"A;B\n1;2\n",
            "/home/fabrica/GEFUS/b.csv": b"A;B\n3;4\n",
        }
    )
    real = sftp.list_directory_with_attr

    def listing(folder):
        if folder.startswith("/home/fabrica/GEFUS"):
            raise paramiko.SSHException("Server connection dropped: ")
        return real(folder)

    sftp.list_directory_with_attr = listing
    folders = ("/home/fabrica/Analise_SNH", "/home/fabrica/GEFUS")
    result = extract(
        sftp_mod, sftp, lambda f, k: None, FakeControl([]), LOAD, md5_file, folders=folders
    )
    assert result["keys"] == [f"snh/raw/sftp/fabrica/Analise_SNH/load_id={LOAD}/a.csv"]
    [error] = result["errors"]
    assert error.startswith("/home/fabrica/GEFUS: ") and "SSHException" in error


def test_access_lands_one_csv_per_table(sftp_mod, monkeypatch, tmp_path):
    table = tmp_path / "t.csv"
    table.write_text("A\n1\n")
    rec = {
        "status": "skipped_no_pii",
        "masked_columns": [],
        "registros_total": 1,
        "registros_alterados": 0,
    }
    monkeypatch.setattr(
        sftp_mod, "export_access", lambda src, workdir: [("CCI_Analitico", str(table), rec)]
    )
    result, landed, _, _, _ = run(sftp_mod, {"/home/fabrica/GEFUS/MC.mdb": b"mdb"})
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/MC.mdb/CCI_Analitico.csv"]


def test_control_lives_in_the_lake(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    ctl = sftp_mod.Control(s3, "bucket", "manual__run")
    rec = {"status": "masked", "masked_columns": [], "registros_total": 1, "registros_alterados": 1}
    ctl.mask("snh/raw/k.csv", rec, "h1", "h2")
    ctl.mask("snh/raw/k.csv", rec, "h1", "h2")  # retry: o mesmo arquivo
    ctl.ingest("/home/fabrica/GEFUS/k.csv", "snh/raw/k.csv", 10, 100, "h1", "success")
    ctl.ingest("/home/fabrica/GEFUS/x.xls", None, 5, 200, None, "unsupported")
    ctl.ingest("/home/fabrica/GEFUS/e.csv", None, 5, 300, None, "error", "boom")
    [mask] = [k for k in s3.objects if k.startswith(sftp_mod.MASKING_PREFIX)]
    assert "/manual__run/" in mask
    [row] = pq.read_table(io.BytesIO(s3.objects[mask][0])).to_pylist()
    assert row["masked_hash"] == "h2" and row["minio_key"] == "snh/raw/k.csv"
    fresh = sftp_mod.Control(s3, "bucket", "outro")
    assert fresh.ingested() == {
        ("/home/fabrica/GEFUS/k.csv", 100),
        ("/home/fabrica/GEFUS/x.xls", 200),
    }
    assert fresh.hashes() == {"h1"}


def test_a_control_row_without_mtime_only_counts_by_hash(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    row = dict.fromkeys(sftp_mod.INGEST_FIELDS) | {
        "sftp_path": "p",
        "file_hash": "h",
        "status": "sucesso",
    }
    sftp_mod.write_rows(s3, "bucket", sftp_mod.INGEST_PREFIX, "run", "p", [row])
    ctl = sftp_mod.Control(s3, "bucket", "outro")
    assert ctl.ingested() == set() and ctl.hashes() == {"h"}


def test_dry_run_reads_the_control_but_writes_nothing(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    sftp_mod.Control(s3, "bucket", "run").ingest("p", None, 1, 1, "h", "success")
    ctl = sftp_mod.Control(s3, "bucket", "run2", write=False)
    ctl.ingest("q", None, 1, 1, "h2", "success")
    ctl.mask("k", {}, "h", "h")
    assert len(s3.objects) == 1 and ctl.ingested() == {("p", 1)}


# transform and report


DS = contract.Dataset(
    source="s",
    name="d",
    path="snh/staging/sftp/fabrica/GEFUS/D_*.parquet",
    file_pattern=re.compile(r"D_\d+\.csv"),
    columns=("id", "nome"),
)


class FakeLake:
    def __init__(self, tmp_path, content):
        self.tmp, self.content, self.sent = tmp_path, content, {}

    def sample_bytes(self, key, n=65536, inicio=0):
        return self.content

    def baixar_para_tempfile(self, key, suffix="", tmpdir=None):
        path = self.tmp / f"in{suffix}"
        path.write_bytes(self.content)
        return str(path)

    def upload_arquivo(self, path, key):
        self.sent[key] = pq.read_table(path).column_names


@pytest.fixture
def tasks(monkeypatch, tmp_path):
    fresh_import(monkeypatch, "conversao.processamento", "conversao", LAKE_TMPDIR=str(tmp_path))
    return fresh_import(monkeypatch, "plugins.datalake.tasks", "plugins")


KEY = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/D_1.csv"


@pytest.mark.parametrize(
    "content, structural",
    [(b"ID;NOME\n1;Ana\n", "approved"), (b"ID;OUTRA\n1;Ana\n", "divergent")],
)
def test_the_contract_never_blocks_a_divergent_file_is_flagged(
    tasks, tmp_path, content, structural
):
    lake = FakeLake(tmp_path, content)
    [rec] = tasks.transform(lake, KEY, "e", True, [DS], lambda ds, all_: None)
    assert rec["status"] == "converted" and rec["structural"] == structural
    assert lake.sent  # in staging either way
    body, failed, notable = tasks.summary({"keys": [KEY]}, [rec])
    assert not failed and notable is (structural == "divergent")


def test_a_divergent_load_is_no_base_for_the_row_variation_rule(tasks, monkeypatch):
    from datetime import datetime, timezone

    monkeypatch.setattr(tasks.contract, "match", lambda key, datasets: DS)
    base = {"status": "converted", "n_linhas": 10, "structural": None}
    rows = [
        {**base, "raw_key": "old", "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc)},
        {**base, "raw_key": "new", "n_linhas": 99, "structural": "divergent",
         "created_at": datetime(2026, 2, 1, tzinfo=timezone.utc)},
    ]  # fmt: skip
    assert tasks.previous_rows(None, "", rows)(DS, [DS]) == 10


def test_record_keeps_the_divergent_flag_in_the_control(tasks):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    rec = dict.fromkeys(tasks.STAGING_FIELDS) | {
        "execution_id": "e", "raw_key": "k", "column_map": {}, "structural": "divergent"
    }  # fmt: skip
    tasks.record(s3, "bucket", [rec])
    [row] = tasks.read_rows(s3, "bucket", tasks.CONTROL_PREFIX)
    assert row["structural"] == "divergent"


def test_report_is_quiet_on_a_clean_run_and_groups_uncataloged(tasks):
    clean = [{"raw_key": KEY, "status": "converted", "structural": "approved"}]
    body, failed, notable = tasks.summary({"keys": [KEY]}, clean)
    assert not failed and not notable

    other = [
        {
            "raw_key": f"snh/raw/sftp/a/load_id={LOAD}/X{i}.csv",
            "status": "uncataloged",
            "structural": None,
        }
        for i in range(3)
    ]
    body, failed, notable = tasks.summary({"keys": [KEY]}, other)
    assert notable and not failed and "snh/raw/sftp/a: 3 arquivo(s)" in body

    _, failed, _ = tasks.summary({"keys": [KEY], "errors": ["x"]}, [])
    assert failed
    _, failed, _ = tasks.summary({"keys": [KEY, KEY]}, clean, lost=1)
    assert failed


def test_record_and_previous_rows_go_through_the_lake(tasks, monkeypatch):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    rec = {f: None for f in tasks.STAGING_FIELDS} | {
        "execution_id": "manual__2026-12-01T10:00:00+00:00", "raw_key": KEY,
        "column_map": {"A": "a"}, "status": "converted", "n_linhas": 10,
    }  # fmt: skip
    tasks.record(s3, "bucket", [rec])
    tasks.record(s3, "bucket", [rec])  # retry: o mesmo arquivo
    tasks.record(s3, "bucket", [rec | {"execution_id": "manual__seguinte", "n_linhas": 12}])
    files = [k for k in s3.objects if k.startswith(tasks.CONTROL_PREFIX)]
    assert len(files) == 2
    [row] = pq.read_table(io.BytesIO(s3.objects[sorted(files)[0]][0])).to_pylist()
    assert row["column_map"] == '{"A": "a"}' and row["created_at"] is not None

    monkeypatch.setattr(tasks.contract, "match", lambda key, datasets: key)
    assert tasks.previous_rows(s3, "bucket")(KEY, []) == 12  # a carga mais nova vence
    assert tasks.previous_rows(s3, "bucket")("outra", []) is None


def test_jailed_login_talks_to_the_server_without_root(sftp_mod):
    """The GEAVO login sees /home/caixa.geavo as `/`; keys and control keep the full path."""
    from scripts.lake_utils import md5_file

    sftp = FakeSftp({"/GEAVO/x.csv": b"A;B\n1;2\n"})
    ctl = FakeControl([])
    result = extract(
        sftp_mod,
        sftp,
        lambda f, k: None,
        ctl,
        LOAD,
        md5_file,
        folders=("/home/caixa.geavo/GEAVO",),
        root="/home/caixa.geavo",
    )
    assert sftp.downloads == ["/GEAVO/x.csv"]
    assert result["keys"] == [f"snh/raw/sftp/caixa.geavo/GEAVO/load_id={LOAD}/x.csv"]
    assert ctl.rows[0][0] == "/home/caixa.geavo/GEAVO/x.csv"


def test_reading_the_control_does_not_head_each_file(sftp_mod):
    """get_key faz um HeadObject antes do GET; com um Parquet por arquivo ingerido, isso
    dobrava a rajada de chamadas no começo do extract e o storage respondia 429."""
    from tests.test_api_ingestion_fgv import FakeS3

    class NoHead(FakeS3):
        def get_key(self, key, bucket):
            raise AssertionError("HeadObject")

    s3 = NoHead()
    sftp_mod.Control(s3, "bucket", "run").ingest("p", None, 1, 1, "h", "success")
    assert sftp_mod.Control(s3, "bucket", "run2").hashes() == {"h"}


def test_one_control_serves_both_logins_and_stays_current(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    ctl = sftp_mod.Control(s3, "bucket", "run")
    assert ctl.hashes() == set()  # read once, at the first login
    ctl.ingest("/home/fabrica/GEFUS/a.csv", "k", 1, 1, "h", "success")
    assert ctl.hashes() == {"h"} and ctl.ingested() == {("/home/fabrica/GEFUS/a.csv", 1)}


def test_land_frees_the_zip_and_the_masked_originals(sftp_mod, tmp_path):
    """O disco do worker acabou com o CadÚnico: o zip e os membros já mascarados saem do
    disco assim que algo os substitui."""
    zipped = tmp_path / "P.zip"
    with zipfile.ZipFile(zipped, "w") as z:
        z.writestr("A.csv", f"CPF;NOME\n{CPF};Ana\n")
        z.writestr("B.csv", "COD;VALOR\n1;2\n")  # sem PII: o próprio membro sobe
    landed = sftp_mod._land(str(zipped), "P.zip", "sftp/fabrica/GEFUS", LOAD, str(tmp_path))
    assert not zipped.exists()
    files = {Path(path).name: rec["status"] for _, path, rec in landed}
    assert files == {"A.csv.masked.csv": "masked", "B.csv": "skipped_no_pii"}
    left = {p.name for p in tmp_path.rglob("*") if p.is_file()}
    assert left == {"A.csv.masked.csv", "B.csv"}


def test_a_zip_that_is_not_a_zip_is_rejected_not_an_error(sftp_mod):
    result, landed, _, ctl, _ = run(sftp_mod, {"/home/fabrica/GEFUS/A.TXT.zip": b"texto"})
    assert not landed and not result["errors"]
    assert "BadZipFile" in result["rejected"][0] and ctl.rows[0][2] == "rejected"


def test_the_same_bytes_re_sent_stay_rejected_and_new_bytes_land(sftp_mod):
    import hashlib

    bad = b"texto"
    result, landed, _, ctl, _ = run(
        sftp_mod,
        {"/home/fabrica/GEFUS/A.TXT.zip": bad, "/home/fabrica/GEFUS/B.csv": b"COD;VALOR\n1;2\n"},
        rejected={hashlib.md5(bad).hexdigest()},
    )
    assert "reenviado sem correção" in result["rejected"][0]
    assert list(landed) == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/B.csv"]


def test_forcing_a_file_skips_the_refusal(sftp_mod):
    """Depois de uma correção do nosso lado (ex.: mapa posicional), `files` reingere."""
    import hashlib

    good = b"COD;VALOR\n1;2\n"
    result, landed, _, _, _ = run(
        sftp_mod,
        {"/home/fabrica/GEFUS/B.csv": good},
        force=("/home/fabrica/GEFUS/B.csv",),
        redownload=True,
        rejected={hashlib.md5(good).hexdigest()},
    )
    assert landed and not result["rejected"]


def test_bytes_that_landed_after_a_refusal_are_a_duplicate_not_rejected(sftp_mod):
    """Recusado, depois reingerido pelo `files`: os mesmos bytes noutro caminho já estão no
    lake, então são duplicados, e não "reenviado sem correção"."""
    import hashlib

    from scripts.lake_utils import md5_file
    from tests.test_api_ingestion_fgv import FakeS3

    good, s3 = b"COD;VALOR\n1;2\n", FakeS3()
    sftp_mod.Control(s3, "bucket", "run1").ingest(
        "/home/fabrica/GEFUS/A.csv", None, 14, 100, hashlib.md5(good).hexdigest(), "rejected"
    )

    def again_run(run_id, files, force=(), redownload=False):
        ctl = sftp_mod.Control(s3, "bucket", run_id)
        folders = ("/home/fabrica/GEFUS",)
        return extract(
            sftp_mod,
            FakeSftp(files),
            lambda f, k: None,
            ctl,
            LOAD,
            md5_file,
            folders=folders,
            files=force,
            redownload=redownload,
        )

    one = ("/home/fabrica/GEFUS/A.csv",)
    assert again_run("run2", {one[0]: good}, one)["rejected"]  # `files` alone: still refused
    forced = again_run("run2", {"/home/fabrica/GEFUS/A.csv": good}, one, redownload=True)
    assert forced["keys"]
    files = {"/home/fabrica/GEFUS/A.csv": good, "/home/fabrica/GEFUS/NOVO/B.csv": good}
    again = again_run("run3", files)
    assert again["duplicates"] == ["/home/fabrica/GEFUS/NOVO/B.csv"] and not again["rejected"]


def test_control_keeps_rejected_apart_and_skips_them_by_path_and_mtime(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    sftp_mod.Control(s3, "bucket", "run").ingest(
        "/home/fabrica/GEFUS/A.zip", None, 5, 100, "ruim", "rejected", "BadZipFile"
    )
    ctl = sftp_mod.Control(s3, "bucket", "run2")
    assert ctl.rejected_hashes() == {"ruim"} and ctl.hashes() == set()
    assert ctl.ingested() == {("/home/fabrica/GEFUS/A.zip", 100)}  # not downloaded again


def test_report_lists_rejected_without_failing(tasks):
    body, failed, notable = tasks.summary(
        {"keys": [], "rejected": ["/x.zip (md5 h): BadZipFile"]}, []
    )
    assert not failed and notable and "pedir reenvio à CAIXA" in body


def test_fresh_tmpdir_drops_what_a_killed_worker_left(sftp_mod, tmp_path):
    left = tmp_path / "sftp_ingest_dag" / "tmpabc" / "CADUNICO.TXT"
    left.parent.mkdir(parents=True)
    left.write_text("x")
    other = tmp_path / "outra_dag.txt"
    other.write_text("fica")
    path = sftp_mod.fresh_tmpdir(str(tmp_path), "sftp_ingest_dag")
    assert Path(path).is_dir() and not any(Path(path).iterdir()) and other.exists()


def test_a_gzip_named_zip_lands_as_the_text_inside(sftp_mod):
    """Os ANDAMENTO_OBRA_*.TXT.zip de ANTERIORES/ são gzip (1f 8b), não zips quebrados."""
    import gzip

    content = gzip.compress(f"CPF;NOME\n{CPF};Ana\n".encode())
    result, landed, _, _, _ = run(sftp_mod, {"/home/fabrica/GEFUS/A.TXT.zip": content})
    key = f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/A.TXT"
    assert result["keys"] == [key] and not result["rejected"] and not result["errors"]
    assert CPF.encode() not in landed[key]


def test_a_truncated_gzip_is_rejected(sftp_mod):
    import gzip

    cut = gzip.compress(b"CPF;NOME\n" * 1000)[:40]
    result, landed, _, _, _ = run(sftp_mod, {"/home/fabrica/GEFUS/A.TXT.zip": cut})
    assert not landed and "EOFError" in result["rejected"][0]


def test_an_empty_member_of_a_zip_is_skipped(sftp_mod):
    """FDS/Legislacao.zip tem um .xlsx de 0 byte; os outros membros pousam."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("vazio.xlsx", b"")
        z.writestr("A.csv", "COD;VALOR\n1;2\n")
    result, _, _, _, _ = run(sftp_mod, {"/home/fabrica/GEFUS/L.zip": buf.getvalue()})
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/L.zip/A.csv"]
    assert not result["rejected"] and not result["errors"]


def test_our_own_value_errors_stay_errors_not_rejected(sftp_mod, monkeypatch):
    """UnicodeDecodeError, ArrowInvalid... são ValueError, mas podem ser bug nosso."""

    def broken(src, key):
        raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bug nosso")

    monkeypatch.setattr(sftp_mod, "mask_file", broken)
    result, _, _, ctl, _ = run(sftp_mod, {"/home/fabrica/GEFUS/X.csv": b"A;B\n1;2\n"})
    assert not result["rejected"] and "UnicodeDecodeError" in result["errors"][0]
    assert ctl.rows[0][2] == "error"


def test_a_full_disk_fails_that_file_and_the_others_land(sftp_mod, monkeypatch):
    """Em prod (07/12) o mkdtemp deu ENOSPC fora do try e derrubou o login inteiro."""
    real, calls = sftp_mod.tempfile.TemporaryDirectory, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise OSError(28, "No space left on device")
        return real(*args, **kwargs)

    # only the workdir of `_one`: the masking makes its own temporary files
    fake = SimpleNamespace(TemporaryDirectory=flaky, gettempdir=sftp_mod.tempfile.gettempdir)
    monkeypatch.setattr(sftp_mod, "tempfile", fake)
    files = {f"/home/fabrica/GEFUS/{n}.csv": f"A;B\n{n};2\n".encode() for n in ("a", "b", "c")}
    result, landed, _, _, _ = run(sftp_mod, files)
    assert sorted(k.rsplit("/", 1)[-1] for k in landed) == ["a.csv", "c.csv"]
    [error] = result["errors"]
    assert error.startswith("/home/fabrica/GEFUS/b.csv: OSError")


def test_a_failing_control_write_does_not_drop_the_login(sftp_mod):
    """A linha de erro (ou de formato sem suporte) recebendo 429 não pode escapar do arquivo."""

    class Throttled(FakeControl):
        def ingest(self, path, key, size, mtime, file_hash, status, error=None):
            if status in ("error", "unsupported"):
                raise RuntimeError("429")
            super().ingest(path, key, size, mtime, file_hash, status, error)

    from scripts.lake_utils import md5_file

    sftp = FakeSftp(
        {
            "/home/fabrica/GEFUS/a.csv": b"A;B\n1;2\n",
            "/home/fabrica/GEFUS/b.xls": b"x",
            "/home/fabrica/GEFUS/c.csv": b"A;B\n3;4\n",
        }
    )
    real = sftp.retrieve_file

    def boom(path, local):
        if path.endswith("c.csv"):
            raise ConnectionError("caiu")
        real(path, local)

    sftp.retrieve_file = boom
    result = extract(
        sftp_mod,
        sftp,
        lambda f, k: None,
        Throttled([]),
        LOAD,
        md5_file,
        folders=("/home/fabrica/GEFUS",),
    )
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/a.csv"]
    assert len(result["errors"]) == 2 and result["unsupported"] == ["/home/fabrica/GEFUS/b.xls"]


def test_landed_picks_the_newest_success_with_the_same_mtime(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3, path = FakeS3(), "/home/fabrica/GEFUS/k.csv"
    for run, key, mtime, status in (
        ("r1", "snh/raw/a/load_id=20260101T000000Z/k.csv", 100, "success"),
        ("r2", "snh/raw/a/load_id=20260102T000000Z/k.csv", 100, "success"),
        ("r3", "snh/raw/a/load_id=20260103T000000Z/k.csv", 100, "error"),
        ("r4", "snh/raw/a/load_id=20260104T000000Z/k.csv", 200, "success"),
    ):
        sftp_mod.Control(s3, "bucket", run).ingest(path, key, 1, mtime, "h", status)
    ctl = sftp_mod.Control(s3, "bucket", "novo")
    assert ctl.landed(path, 100, 1) == "snh/raw/a/load_id=20260102T000000Z/k.csv"
    assert ctl.landed(path, 300, 1) is None and ctl.landed("/outro.csv", 100, 1) is None
    assert ctl.landed(path, 100, 2) is None  # same mtime, another size


def test_landed_in_run_reads_only_the_object_of_the_run(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    class Counting(FakeS3):
        def __init__(self):
            super().__init__()
            self.reads = []

        def check_for_key(self, key, bucket):
            return key in self.objects

        def get_key(self, key, bucket):
            self.reads.append(key)
            return super().get_key(key, bucket)

    s3, path = Counting(), "/home/fabrica/GEFUS/k.csv"
    sftp_mod.Control(s3, "bucket", "r1").ingest(path, "k", 1, 1, "h", "success")
    sftp_mod.Control(s3, "bucket", "r1").ingest("/outro.csv", "o", 1, 1, "h2", "success")
    sftp_mod.Control(s3, "bucket", "r2").ingest("/falhou.csv", None, 1, 1, None, "error")
    ctl = sftp_mod.Control(s3, "bucket", "r1")
    assert ctl.landed_in_run(path, 1) and not ctl.landed_in_run("/nao_pousou.csv", 1)
    assert not ctl.landed_in_run(path, 2)  # the file changed on the server since this row
    assert set(s3.reads) == {s3.reads[0]} and "/r1/" in s3.reads[0]  # one object, never the log
    assert not sftp_mod.Control(s3, "bucket", "r2").landed_in_run("/falhou.csv", 1)


# the tasks of the DAG: where the decision not to download is made


@pytest.fixture
def dag(monkeypatch):  # noqa: C901 - the fakes of the tasks live inside it
    from datetime import datetime, timezone

    from dags.snh.data_ingest.sftp import sftp_ingest_dag as mod

    state = SimpleNamespace(
        downloads=[], in_run=False, params={}, pulled={}, fail=False, try_number=1, max_tries=1,
        pushed={}, in_control=False, in_lake=False, found=[], lost=[], known_seen=None, landed_seen=None,
    )  # fmt: skip

    class Sftp:
        def __init__(self, ssh_conn_id):
            pass

        def get_managed_conn(self):
            return nullcontext()

        def retrieve_file(self, path, local):
            state.downloads.append(path)

    class Ctl:
        def __init__(self, *args, **kwargs):
            pass

        def landed_in_run(self, path, mtime):
            return state.in_run

        def landed(self, path, mtime, size):
            return "snh/raw/k.csv" if state.in_control else None

        def hashes(self):
            return set()

        def lost_hashes(self, path, in_raw):
            return state.lost

        def landed_files(self):
            return {"hm": ["k0"]}

        rejected_hashes = hashes

    def one(
        sftp,
        upload,
        control,
        load,
        md5,
        tmpdir,
        entry,
        known,
        result,
        root="",
        rejected=None,
        landed=None,
        exists=None,
    ):
        state.known_seen, state.landed_seen = known, landed
        sftp.retrieve_file(entry[0], "")
        result["errors" if state.fail else "keys"].append(entry[0])

    def context():
        ti = SimpleNamespace(
            try_number=state.try_number,
            max_tries=state.max_tries,
            xcom_pull=lambda task_ids, key="return_value", map_indexes=None: state.pulled.get(
                (task_ids, key)
            ),
            xcom_push=lambda key, value: state.pushed.__setitem__(key, value),
        )
        return {
            "params": {"dry_run": False, "redownload": False, "limit": 0, "files": []}
            | state.params,
            "run_id": "r",
            "dag_run": SimpleNamespace(run_after=datetime(2026, 2, 1, tzinfo=timezone.utc)),
            "ti": ti,
        }

    hook = SimpleNamespace(check_for_key=lambda key, bucket: state.in_lake)
    lake = SimpleNamespace(hook=hook, bucket="b", prefix="", upload_arquivo=None)
    monkeypatch.setattr(mod, "pending", lambda sftp, control, **kw: (state.found, _listing()))
    monkeypatch.setattr(mod, "get_current_context", context)
    monkeypatch.setattr(mod, "_lake", lambda dry: lake)
    monkeypatch.setattr(mod, "SFTPHook", Sftp)
    monkeypatch.setattr(mod, "Control", Ctl)
    monkeypatch.setattr(mod, "_one", one)
    monkeypatch.setattr(mod, "fresh_tmpdir", lambda base, name: "/tmp")
    state.mod = mod
    return state


def _listing():
    return {"keys": [], "errors": [], "unsupported": [], "duplicates": [], "rejected": []}


def entry(landed=False):
    return {
        "conn_id": "sftp_mcid", "root": "", "path": "/home/fabrica/GEFUS/A.csv",
        "size": 1, "mtime": 100, "landed": landed,
    }  # fmt: skip


def task_of(dag, task_id):
    return dag.mod.dag_instance.get_task(task_id).python_callable


def test_a_forced_file_already_landed_is_not_downloaded(dag):
    out = task_of(dag, "extract_load")(entry(landed=True))
    assert dag.downloads == [] and out["already"] == ["/home/fabrica/GEFUS/A.csv"]
    assert out["keys"] == [] and out["errors"] == []


def test_a_retry_whose_run_already_landed_the_file_is_not_downloaded(dag):
    dag.in_run = True
    out = task_of(dag, "extract_load")(entry())
    assert dag.downloads == [] and out["already"]


def test_redownload_and_dry_run_download_again(dag):
    for params in ({"redownload": True}, {"dry_run": True}):
        dag.downloads.clear()
        dag.params, dag.in_run = params, True
        out = task_of(dag, "extract_load")(entry(landed=True))
        assert dag.downloads == ["/home/fabrica/GEFUS/A.csv"] and not out["already"]


def test_an_unlanded_file_is_downloaded(dag):
    out = task_of(dag, "extract_load")(entry())
    assert dag.downloads == ["/home/fabrica/GEFUS/A.csv"] and out["keys"] and not out["already"]


def test_an_error_raises_while_there_is_a_try_left_and_is_returned_on_the_last(dag):
    dag.fail = True
    with pytest.raises(RuntimeError):
        task_of(dag, "extract_load")(entry())
    dag.try_number = 2  # the last one: the error goes to the report
    assert task_of(dag, "extract_load")(entry())["errors"]


NO_PLAN = {("list_conversions", "result"): {"keys": []}}


def pulled(dag, entries, plan=None, result=None):
    dag.pulled = {
        ("list_files", "return_value"): entries,
        ("list_files", "result"): result or {"keys": [], "errors": []},
        ("list_conversions", "result"): plan,
    }


def test_report_fails_instead_of_skipping_when_a_file_task_left_no_result(dag):
    report = task_of(dag, "report")
    pulled(dag, [entry()], NO_PLAN[("list_conversions", "result")])
    with pytest.raises(dag.mod.AirflowFailException):
        report([], [])
    pulled(dag, [], {"keys": []})
    with pytest.raises(dag.mod.AirflowSkipException):
        report([], [])
    done = {"keys": ["k"], "errors": [], "duplicates": [], "rejected": [], "already": ["p"]}
    pulled(dag, [entry()], {"keys": []})
    report([done], [])  # landed or already in raw: green


def test_report_fails_with_a_conversion_error_or_a_lost_conversion(dag):
    report, done = task_of(dag, "report"), {
        "keys": [], "errors": [], "duplicates": [], "rejected": [], "already": []
    }  # fmt: skip
    plan = {"keys": ["k1", "k2"], "errors": [], "unchanged": 0}
    pulled(dag, [entry()], plan)
    with pytest.raises(dag.mod.AirflowFailException):  # k2 left no result
        report([done], [[{"raw_key": "k1", "status": "converted", "structural": "approved"}]])
    ok = [[{"raw_key": k, "status": "converted", "structural": "approved"}] for k in ("k1", "k2")]
    report([done], ok)  # everything converted: green
    err = [[{"raw_key": "k1", "status": "converted"}], [{"raw_key": "k2", "status": "error"}]]
    with pytest.raises(dag.mod.AirflowFailException):
        report([done], err)
    pulled(dag, [entry()], None)  # list_conversions failed
    with pytest.raises(dag.mod.AirflowFailException):
        report([done], [])
    pulled(dag, [entry()], None)
    dag.params = {"dry_run": True}  # a dry run converts nothing: not a failure
    report([{**done, "keys": ["k"]}], [])


def test_report_is_a_leaf_and_the_dbt_waits_for_the_conversion_through_anything_converted(dag):
    d = dag.mod.dag_instance
    assert d.get_task("report").downstream_task_ids == set()
    assert d.get_task("list_conversions").upstream_task_ids == {"extract_load"}
    assert d.get_task("transform").upstream_task_ids == {"list_conversions"}
    assert d.get_task("anything_converted").upstream_task_ids == {"transform"}
    assert d.get_task("trigger_dbt").upstream_task_ids == {"anything_converted"}
    assert d.get_task("anything_converted").trigger_rule == "all_done"
    assert d.get_task("trigger_dbt").trigger_dag_id == "mcid_cosmos_dag"
    assert {"not_dry_run", "trigger_lake_transform"}.isdisjoint(d.task_ids)


def test_report_fails_when_list_files_failed_even_with_an_empty_result(dag):
    dag.pulled = {("list_files", "result"): {"keys": []}}  # no return value: the task failed
    with pytest.raises(dag.mod.AirflowFailException, match="SFTP com erro"):
        task_of(dag, "report")([], [])


def test_a_forced_file_the_raw_lost_lands_again_but_its_bytes_elsewhere_stay_duplicates(dag):
    dag.params = {"files": ["/home/fabrica/GEFUS/A.csv"]}
    dag.found = [("/home/fabrica/GEFUS/A.csv", 1, 100)]
    dag.lost = ["h1"]
    [e] = task_of(dag, "list_files")()
    assert e["ignore_hash"] == ["h1"]
    dag.pulled = {("list_files", "known"): {"hashes": ["h1", "h9"], "rejected": []}}
    task_of(dag, "extract_load")(e)
    assert dag.known_seen == {"h9"}  # a copy under another path still is a duplicate
    dag.params = {}
    assert all(e["ignore_hash"] == [] for e in task_of(dag, "list_files")())


def test_extract_load_adds_what_the_earlier_ones_landed_and_redownload_sends_none(dag):
    dag.pulled = {
        ("list_files", "known"): {"hashes": [], "rejected": [], "landed": {"h1:a": ["k1"]}}
    }
    task_of(dag, "extract_load")(entry())
    assert dag.landed_seen == {"h1:a": ["k1"]}  # nothing pulled yet
    dag.pulled[("extract_load", "return_value")] = [{"landed": {"h2:b": ["k2"]}}, None, {}]
    task_of(dag, "extract_load")(entry())
    assert dag.landed_seen == {"h1:a": ["k1"], "h2:b": ["k2"]}
    dag.pulled[("extract_load", "return_value")] = {"landed": {"h1:a": ["k3"]}}  # a single dict
    task_of(dag, "extract_load")(entry())
    assert dag.landed_seen == {"h1:a": ["k1", "k3"]}
    dag.params = {"redownload": True}
    task_of(dag, "extract_load")(entry())
    assert dag.landed_seen == {}
    dag.params = {}
    task_of(dag, "list_files")()
    assert dag.pushed["known"]["landed"] == {"hm": ["k0"]}
    dag.params = {"redownload": True}
    task_of(dag, "list_files")()
    assert dag.pushed["known"]["landed"] == {}


def test_control_lost_hashes_are_the_ones_of_the_path_missing_from_the_raw(sftp_mod):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    for run, row in enumerate(
        [
            ("/p/A.csv", "k/a1", "h1", "success"),  # gone from the raw
            ("/p/A.csv", "k/a2", "h2", "success"),  # still there
            ("/p/B.csv", "k/b", "h3", "success"),  # another path, gone
            ("/p/C.csv", "k/c", "h2", "success"),  # a copy of h2
            ("/p/A.csv", None, "h4", "duplicate"),
        ]
    ):  # one run each: a row per path and run
        path, key, file_hash, status = row
        sftp_mod.Control(s3, "bucket", f"run{run}").ingest(path, key, 1, 100, file_hash, status)
    ctl = sftp_mod.Control(s3, "bucket", "read")
    assert ctl.lost_hashes("/p/A.csv", lambda k: k == "k/a2") == ["h1"]
    assert ctl.lost_hashes("/p/A.csv", lambda k: k == "k/c") == ["h1"]
    assert ctl.lost_hashes("/p/A.csv", lambda k: False) == ["h1", "h2"]


def test_known_hashes_go_empty_only_with_redownload(dag):
    class Ctl:
        def __init__(self, *args, **kwargs):
            pass

        def landed(self, path, mtime, size):
            return None

        def lost_hashes(self, path, in_raw):
            return []

        def landed_files(self):
            return {}

        def hashes(self):
            return {"h1"}

        def rejected_hashes(self):
            return {"h2"}

    dag.mod.Control = Ctl
    dag.found = [("/home/fabrica/GEFUS/A.csv", 1, 100)]
    for params, known in (
        (
            {"files": ["/home/fabrica/GEFUS/A.csv"]},
            {"hashes": ["h1"], "rejected": ["h2"], "landed": {}},
        ),
        (
            {"files": ["/home/fabrica/GEFUS/A.csv"], "redownload": True},
            {"hashes": [], "rejected": [], "landed": {}},
        ),
        ({}, {"hashes": ["h1"], "rejected": ["h2"], "landed": {}}),
    ):
        dag.params = params
        task_of(dag, "list_files")()
        assert dag.pushed["known"] == known


def test_a_forced_file_missing_from_the_lake_is_downloaded_not_marked_landed(dag):
    dag.params = {"files": ["/home/fabrica/GEFUS/A.csv"]}
    dag.found = [("/home/fabrica/GEFUS/A.csv", 1, 100)]
    dag.in_control = True
    [e] = task_of(dag, "list_files")()
    assert e["landed"] is False  # the control says landed, the lake does not have the key
    dag.in_lake = True
    [e] = task_of(dag, "list_files")()
    assert e["landed"] is True


def test_list_files_returns_at_most_max_files_and_says_how_many_are_left(dag):
    dag.found = [(f"/home/fabrica/GEFUS/{i}.csv", 1, 100) for i in range(dag.mod.MAX_FILES + 5)]
    dag.params = {"files": ["/home/fabrica/GEFUS/0.csv"]}  # one login only
    entries = task_of(dag, "list_files")()
    assert len(entries) == dag.mod.MAX_FILES
    result = dag.pushed["result"]
    assert result["left"] == ["5 arquivo(s) para a próxima execução"]
    pulled(dag, entries[:1], {"keys": []}, result)
    done = {"keys": [], "errors": [], "duplicates": [], "rejected": [], "already": []}
    task_of(dag, "report")([done], [])  # not a failure


def test_report_skips_when_the_only_news_are_superseded_waiting_for_a_pending_newest(dag):
    waiting = {"keys": [], "superseded": ["k"], "superseded_final": []}
    pulled(dag, [], waiting)
    with pytest.raises(dag.mod.AirflowSkipException):
        task_of(dag, "report")([], [])
    pulled(dag, [], {**waiting, "superseded_final": ["k"]})
    task_of(dag, "report")([], [])  # a final row was written: worth a line in the log


def test_lost_hashes_follow_the_origin_of_a_moved_file(sftp_mod):
    s3, _ = _moved_world(sftp_mod)  # the origin landed as snh/raw/x with hash "hm"
    result, _ = _again(sftp_mod, s3, "run1")  # `_moved` records the real row for the new path
    assert result["moved"]
    new = "/home/fabrica/GEFUS/m.csv"
    ctl = sftp_mod.Control(s3, "bucket", "run2")
    assert ctl.lost_hashes(new, lambda key: False) == ["hm"]  # the raw lost the origin key
    assert ctl.lost_hashes(new, lambda key: key == "snh/raw/x") == []


class FailingSftp(FakeSftp):
    def list_directory_with_attr(self, folder):
        if folder.endswith("SUMIU"):
            raise OSError("no such folder")
        return super().list_directory_with_attr(folder)


def test_a_listing_failure_turns_moved_off(sftp_mod):
    from scripts.lake_utils import md5_file

    s3, _ = _moved_world(sftp_mod)
    sftp = FailingSftp({"/home/fabrica/GEFUS/m.csv": A})
    result = extract(
        sftp_mod, sftp, lambda f, k: None, sftp_mod.Control(s3, "bucket", "r1"), LOAD, md5_file,
        folders=("/home/fabrica/GEFUS", "/home/fabrica/SUMIU"),
    )  # fmt: skip
    assert result["moved"] == [] and result["errors"]
    assert "/home/fabrica/GEFUS/m.csv" in sftp.downloads

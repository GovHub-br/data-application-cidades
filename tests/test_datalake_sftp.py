"""The new SFTP ingestion (plugins/datalake): extract, transform and report, with fakes."""

import io
from contextlib import contextmanager
import re
import stat
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from plugins.datalake import contract
from tests.conftest import fresh_import

LOAD = "20261111T050000Z"
CPF = "52998224725"


class FakeRemoteFile:
    def __init__(self, content: bytes, reads: list):
        self.content, self.reads = content, reads

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def stat(self):
        return SimpleNamespace(st_size=len(self.content))

    def readv(self, chunks):
        self.reads.append(list(chunks))
        for offset, length in chunks:
            yield self.content[offset : offset + length]


class FakeSftp:
    """SFTPHook: the listing, and `get_managed_conn` yielding the paramiko client (itself)."""

    def __init__(self, files: dict):
        self.files, self.downloads, self.reads = files, [], []

    @contextmanager
    def get_managed_conn(self):
        yield self

    def open(self, path, mode="rb"):
        self.downloads.append(path)
        return FakeRemoteFile(self.files[path], self.reads)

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


class FakeControl:
    def __init__(self, events, seen=(), hashes=(), rejected=()):
        self.events, self.seen, self.known = events, set(seen), set(hashes)
        self.refused = set(rejected)
        self.rows, self.hashed = [], []

    def ingested(self):
        return self.seen

    def hashes(self):
        return self.known

    def rejected_hashes(self):
        return self.refused

    def ingest(self, path, key, size, mtime, file_hash, status, error=None):
        self.rows.append((path, key, status))
        self.hashed.append((path, file_hash, status))

    def mask(self, key, rec, source_hash, landed_hash):
        self.events.append(("mask", key, rec["status"]))


@pytest.fixture
def sftp_mod(monkeypatch):
    return fresh_import(
        monkeypatch, "plugins.datalake.sftp", "plugins", "mascaramento", MASKING_HMAC_SECRET="s"
    )


def run(mod, files, force=(), **control):
    from scripts.lake_utils import md5_file

    events, landed = [], {}

    def upload(path, key):
        events.append(("upload", key))
        with open(path, "rb") as f:
            landed[key] = f.read()

    ctl = FakeControl(events, **control)
    sftp = FakeSftp(files)
    result = mod.extract(
        sftp, upload, ctl, LOAD, md5_file, folders=("/home/fabrica/GEFUS",), files=force
    )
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
        seen={(seen, 100)},
        hashes={hashlib.md5(files[seen]).hexdigest()},
    )
    assert sftp.downloads == [seen]
    assert list(landed) == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/visto.csv"]
    assert result["errors"] == [
        "/home/fabrica/GEFUS/nao_existe.csv: não encontrado nas pastas monitoradas"
    ]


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
    result = sftp_mod.extract(sftp, lambda f, k: None, ctl, LOAD, md5_file, folders=folders)
    [error] = result["errors"]
    assert error.startswith("/home/sumiu: pasta inexistente")
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/X.csv"]


def test_a_dropped_session_while_listing_keeps_what_landed(sftp_mod):
    """Sessão SSH que cai vira SSHException no paramiko, que não é OSError: escapando do
    `extract`, as chaves que a pasta anterior já pousou nunca chegariam ao `transform`."""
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
    result = sftp_mod.extract(
        sftp, lambda f, k: None, FakeControl([]), LOAD, md5_file, folders=folders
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
    "content, status, sent",
    [(b"ID;NOME\n1;Ana\n", "converted", True), (b"ID;OUTRA\n1;Ana\n", "quarantined", False)],
)
def test_transform_lets_into_staging_only_what_fits_the_contract(
    tasks, tmp_path, content, status, sent
):
    lake = FakeLake(tmp_path, content)
    [rec] = tasks.transform(lake, KEY, "e", True, [DS], lambda ds, all_: None)
    assert rec["status"] == status
    assert bool(lake.sent) is sent


def test_transform_leaves_uncataloged_in_raw(tasks, tmp_path):
    lake = FakeLake(tmp_path, b"A\n1\n")
    [rec] = tasks.transform(
        lake, KEY.replace("D_1", "OUTRO"), "e", True, [DS], lambda ds, all_: None
    )
    assert rec["status"] == "uncataloged" and not lake.sent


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
    result = sftp_mod.extract(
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

    def extract(run_id, files, force=()):
        ctl = sftp_mod.Control(s3, "bucket", run_id)
        folders = ("/home/fabrica/GEFUS",)
        return sftp_mod.extract(
            FakeSftp(files), lambda f, k: None, ctl, LOAD, md5_file, folders=folders, files=force
        )

    forced = extract("run2", {"/home/fabrica/GEFUS/A.csv": good}, ("/home/fabrica/GEFUS/A.csv",))
    assert forced["keys"]
    files = {"/home/fabrica/GEFUS/A.csv": good, "/home/fabrica/GEFUS/NOVO/A.csv": good}
    again = extract("run3", files)
    assert again["duplicates"] == ["/home/fabrica/GEFUS/NOVO/A.csv"] and not again["rejected"]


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
    real = sftp.open

    def boom(path, mode="rb"):
        if path.endswith("c.csv"):
            raise ConnectionError("caiu")
        return real(path, mode)

    sftp.open = boom
    result = sftp_mod.extract(
        sftp, lambda f, k: None, Throttled([]), LOAD, md5_file, folders=("/home/fabrica/GEFUS",)
    )
    assert result["keys"] == [f"snh/raw/sftp/fabrica/GEFUS/load_id={LOAD}/a.csv"]
    assert len(result["errors"]) == 2 and result["unsupported"] == ["/home/fabrica/GEFUS/b.xls"]


def test_download_goes_in_windows_with_bounded_memory(sftp_mod, monkeypatch, tmp_path):
    """O `get` do paramiko pré-busca o arquivo inteiro e guarda na memória o que ainda não foi
    gravado: o zip de 11 GB do CadÚnico derrubava o pod. A cópia vai em janelas."""
    monkeypatch.setattr(sftp_mod, "DOWNLOAD_WINDOW", 10)
    monkeypatch.setattr(sftp_mod, "DOWNLOAD_CHUNK", 4)
    content = bytes(range(256)) * 3 + b"fim"  # 771 bytes: the last window is partial
    sftp = FakeSftp({"/x/CADUNICO.zip": content})
    local = tmp_path / "CADUNICO.zip"
    sftp_mod.download(sftp, "/x/CADUNICO.zip", str(local))
    assert local.read_bytes() == content
    assert len(sftp.reads) == 78  # ceil(771 / 10) windows, one readv each
    assert all(sum(length for _, length in window) <= 10 for window in sftp.reads)


def test_download_of_an_empty_file(sftp_mod, tmp_path):
    sftp = FakeSftp({"/x/vazio.txt": b""})
    sftp_mod.download(sftp, "/x/vazio.txt", str(tmp_path / "vazio.txt"))
    assert (tmp_path / "vazio.txt").read_bytes() == b"" and sftp.reads == []

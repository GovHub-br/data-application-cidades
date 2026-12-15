"""The hand-uploaded channel (lake_transform_dag): selection, conversion and report, with fakes."""

import io
import re
import shutil
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from tests.conftest import fresh_import
from tests.test_datalake_sftp import DS, FakeLake

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
SP = "snh/raw/sharepoint/Pasta"
GEFUS = "snh/raw/sftp/fabrica/GEFUS"


def obj(key, etag="e1", size=10):
    return {"key": key, "size": size, "etag": etag}


def row(key, status="converted", etag=None, created=T0 + timedelta(hours=1), md5="h1", n=5):
    return {"raw_key": key, "status": status, "source_etag": etag, "created_at": created,
            "source_hash": md5, "n_linhas": n}  # fmt: skip


@pytest.fixture
def legacy(monkeypatch, tmp_path):
    return fresh_import(
        monkeypatch, "plugins.datalake.legacy", "plugins", "conversao", LAKE_TMPDIR=str(tmp_path)
    )


def keys(legacy, listing, rows=(), dataset=DS, **kw):
    items, result = legacy.select(listing, list(rows), [dataset], **kw)
    return [i["key"] for i in items], result


def test_only_flat_files_of_the_channel_go_to_conversion(legacy):
    listing = [
        obj(f"{SP}/a.csv"),
        obj(f"{SP}/"),  # folder marker
        obj(f"{SP}/~$a.xlsx"),  # Excel lock file
        obj("snh/raw/sharepoint/Pasta/load_id=20261111T050000Z/D_1.csv"),  # not the SFTP channel
        obj(f"{SP}/b.xls"),  # nothing reads it
        obj("snh/raw/abecip/2026-10/x.json"),  # outside the channel
        obj(f"{SP}/c.txt"),
        obj(f"{SP}/outra/c.csv"),  # twin of c.txt: the csv wins
    ]
    got, result = keys(legacy, listing)
    assert got == [f"{SP}/a.csv", f"{SP}/outra/c.csv"]
    assert result["twins"] == 1


HISTORICO = replace(DS, historico=True)  # the whole series is converted: no `superseded`
LANDED = f"{GEFUS}/load_id=20261111T050000Z/D_1.csv"


def test_ingested_takes_the_landed_sftp_keys_left_without_a_final_row(legacy):
    older = f"{GEFUS}/load_id=20261110T050000Z/D_1.csv"  # landed by an earlier run, never converted
    listing = [
        obj(older), obj(LANDED, "e1"), obj(f"{GEFUS}/D_1.csv"), obj(f"{SP}/a.csv"),
        obj("snh/raw/sharepoint/Pasta/load_id=20261111T050000Z/D_1.csv"),
    ]  # fmt: skip
    got, _ = keys(legacy, listing, ingested=True, dataset=HISTORICO)
    assert got == [older, LANDED]
    got, result = keys(legacy, listing, [row(LANDED, etag="e1")], ingested=True, dataset=HISTORICO)
    assert got == [older] and result["unchanged"] == 1


def test_the_manual_channel_ignores_the_load_id_keys(legacy):
    got, _ = keys(legacy, [obj(LANDED), obj(f"{SP}/a.csv")], ingested=False)
    assert got == [f"{SP}/a.csv"]


def test_a_landed_key_converted_by_the_ingestion_is_skipped_without_an_etag(legacy):
    """The ingestion DAG recorded no ETag, and a `load_id=` key is never rewritten."""
    got, result = keys(legacy, [obj(LANDED, "e9")], [row(LANDED)], ingested=True)
    assert got == [] and result["unchanged"] == 1
    got, _ = keys(legacy, [obj(LANDED, "e9")], [row(LANDED, status="error")], ingested=True)
    assert got == [LANDED]  # an error is tried again
    got, _ = keys(legacy, [obj(f"{SP}/a.csv", "e9")], [row(f"{SP}/a.csv")])
    assert got == [f"{SP}/a.csv"]  # a flat key rewritten in place needs its ETag


def test_a_landed_key_needs_no_masking_tag_and_a_flat_one_does(legacy):
    got, result = keys(legacy, [obj(LANDED)], is_released=lambda key: False, ingested=True)
    assert got == [LANDED] and result["held"] == []
    got, result = keys(legacy, [obj(f"{SP}/a.csv")], is_released=lambda key: False)
    assert got == [] and result["held"] == [f"{SP}/a.csv"]


def test_a_landed_key_without_contract_stays_in_raw_but_a_flat_one_is_converted(legacy):
    other = f"{GEFUS}/load_id=20261111T050000Z/SEM_CONTRATO.csv"
    items, result = legacy.select([obj(other)], [], [DS], ingested=True)
    assert items == [] and result["uncataloged"] == 1 and not result["errors"]
    items, result = legacy.select([obj(f"{SP}/sem_contrato.csv")], [], [DS])
    assert [i["key"] for i in items] == [f"{SP}/sem_contrato.csv"] and result["uncataloged"] == 0
    body, failed, notable = legacy.report({"keys": [], "errors": [], "uncataloged": 1}, [])
    assert "Sem contrato (ficam na raw): 1" in body and not failed


def test_loads_of_the_same_file_are_not_twins_of_each_other(legacy):
    older = f"{GEFUS}/load_id=20261110T050000Z/D_1.csv"
    got, result = keys(legacy, [obj(older), obj(LANDED)], ingested=True, dataset=HISTORICO)
    assert got == [older, LANDED] and result["twins"] == 0


def _load(n, name):
    return f"{GEFUS}/load_id=2026110{n}T050000Z/{name}"


SERIE = replace(DS, file_pattern=re.compile(r"D_\d+\.(csv|txt)"))


def serie(legacy, listing, rows=(), dataset=SERIE):
    items, result = legacy.select(listing, list(rows), [dataset], ingested=True)
    return [i["key"] for i in items], result


def test_a_series_converts_only_the_newest_and_supersedes_the_older_pending(legacy):
    d1, d2, d3 = _load(1, "D_20260101.csv"), _load(2, "D_20260201.csv"), _load(3, "D_20260301.csv")
    got, result = serie(legacy, [obj(d3), obj(d1), obj(d2)])
    assert got == [d3] and sorted(result["superseded"]) == [d1, d2]
    assert result["superseded_by"][d1] == "D20260301" and result["superseded_final"] == []
    # the same name delivered again: the newest load wins, as in arquivo_mais_recente.sql
    again = _load(4, "D_20260301.csv")
    got, result = serie(legacy, [obj(d3), obj(again)])
    assert got == [again] and result["superseded"] == [d3]


def test_the_extension_does_not_decide_the_newest(legacy):
    """The dbt compares `.parquet` names: a `.txt` and a `.csv` of the same name tie, the load decides."""
    old, new = _load(1, "D_20260301.txt"), _load(2, "D_20260301.csv")
    got, result = serie(legacy, [obj(old), obj(new)], [row(old)])
    assert got == [new] and result["superseded"] == []


def test_the_newest_already_converted_supersedes_every_older_pending(legacy):
    d1, d2, d3 = _load(1, "D_20260101.csv"), _load(2, "D_20260201.csv"), _load(3, "D_20260301.csv")
    got, result = serie(legacy, [obj(d1), obj(d2), obj(d3)], [row(d3)])
    assert got == [] and sorted(result["superseded"]) == [d1, d2] and result["unchanged"] == 1
    assert sorted(result["superseded_final"]) == [d1, d2]
    # a pending one newer than the converted one is the item
    d4 = _load(4, "D_20260401.csv")
    got, result = serie(legacy, [obj(d1), obj(d3), obj(d4)], [row(d3)])
    assert got == [d4] and result["superseded"] == [d1] and result["superseded_final"] == []


def test_a_dataset_marked_historico_converts_every_file(legacy):
    d1, d2 = _load(1, "D_20260101.csv"), _load(2, "D_20260201.csv")
    got, result = serie(legacy, [obj(d1), obj(d2)], dataset=replace(SERIE, historico=True))
    assert got == [d1, d2] and result["superseded"] == []


def test_the_series_of_one_dataset_do_not_supersede_another(legacy):
    other = replace(SERIE, name="o", file_pattern=re.compile(r"O_\d+\.csv"))
    d1, o1 = _load(1, "D_20260101.csv"), _load(1, "O_20250101.csv")
    items, result = legacy.select([obj(d1), obj(o1)], [], [SERIE, other], ingested=True)
    assert [i["key"] for i in items] == [d1, o1] and result["superseded"] == []


def test_the_manual_channel_keeps_every_file(legacy):
    got, result = keys(legacy, [obj(f"{SP}/D_1.csv"), obj(f"{SP}/D_2.csv")])
    assert got == [f"{SP}/D_1.csv", f"{SP}/D_2.csv"] and result["superseded"] == []


def test_superseded_leave_the_queue_with_a_final_row_and_the_limit_counts_only_items(legacy):
    from types import SimpleNamespace

    from tests.test_api_ingestion_fgv import FakeS3

    d1, d2, d3 = _load(1, "D_20260101.csv"), _load(2, "D_20260201.csv"), _load(3, "D_20260301.csv")
    listing = [obj(d1), obj(d2), obj(d3)]
    lake = SimpleNamespace(hook=FakeS3(), bucket="b")
    s3 = lake.hook
    # newest still pending: the older ones only wait, with no final row (it may fail)
    items, result = legacy.select(listing, [], [SERIE], ingested=True, limit=1)
    assert [i["key"] for i in items] == [d3] and result["left"] == 0
    legacy.mark_superseded(lake, result, "run-1")
    assert legacy.read_rows(s3, "b", legacy.CONTROL_PREFIX) == []
    # the newest failed: the dispute repeats and nothing is lost
    items, result = legacy.select(listing, [row(d3, status="error")], [SERIE], ingested=True)
    assert [i["key"] for i in items] == [d3] and sorted(result["superseded"]) == [d1, d2]
    # the newest converted: the older ones get the final row
    items, result = legacy.select(listing, [row(d3)], [SERIE], ingested=True)
    legacy.mark_superseded(lake, result, "run-2")
    rows = legacy.read_rows(s3, "b", legacy.CONTROL_PREFIX)
    assert sorted((r["raw_key"], r["status"], r["error_message"]) for r in rows) == [
        (d1, "skipped_superseded", "superado por D20260301"),
        (d2, "skipped_superseded", "superado por D20260301"),
    ]
    # next run: they are final rows, nothing superseded is left
    items, result = legacy.select(listing, [row(d3), *rows], [SERIE], ingested=True)
    assert items == [] and result["superseded"] == [] and result["unchanged"] == 3
    body, failed, _ = legacy.report({"keys": [], "superseded": [d1, d2]}, [])
    assert "Superados por um arquivo mais recente (sem conversão): 2" in body and not failed


def test_anything_converted_looks_for_a_converted_among_the_errors(legacy):
    err, ok = [{"status": "error"}], [{"status": "converted"}, {"status": "skipped_already"}]
    assert legacy.anything_converted([err, ok, err])
    assert not legacy.anything_converted([err, [{"status": "skipped_already"}], []])
    assert not legacy.anything_converted([])


def test_an_etag_already_converted_is_skipped_without_download(legacy):
    listing = [obj(f"{SP}/a.csv", "e1"), obj(f"{SP}/b.csv", "e2")]
    rows = [row(f"{SP}/a.csv", etag="e1"), row(f"{SP}/b.csv", etag="old")]  # b was rewritten
    got, result = keys(legacy, listing, rows)
    assert got == [f"{SP}/b.csv"] and result["unchanged"] == 1


def test_a_row_without_etag_does_not_skip_the_object(legacy):
    """Only the ETag skips without download: an old row without one sends the object to the
    conversion, which skips it after the download when the md5 was already converted."""
    listing = [obj(f"{SP}/a.csv"), obj(f"{SP}/b.csv")]
    rows = [row(f"{SP}/a.csv"), row(f"{SP}/b.csv", status="error", etag="e1")]
    items, result = legacy.select(listing, rows, [DS])
    assert [i["key"] for i in items] == [f"{SP}/a.csv", f"{SP}/b.csv"]
    assert items[0]["hashes"] == ["h1"] and result["unchanged"] == 0


def test_a_file_without_header_is_not_tried_again_but_an_old_quarantine_is(legacy):
    listing = [obj(f"{SP}/a.csv"), obj(f"{SP}/b.csv")]
    rows = [row(f"{SP}/a.csv", "quarantined", "e1"), row(f"{SP}/b.csv", "skipped_no_header", "e1")]
    got, result = keys(legacy, listing, rows)
    assert got == [f"{SP}/a.csv"] and result["unchanged"] == 1


def test_the_known_hashes_go_with_the_item(legacy):
    listing = [obj(f"{SP}/a.csv", "e2")]
    rows = [row(f"{SP}/a.csv", md5="h1"), row(f"{SP}/a.csv", status="error", md5="h9")]
    [item], _ = legacy.select(listing, rows, [DS])
    assert item["hashes"] == ["h1"] and item["etag"] == "e2"


def test_with_masking_on_only_what_the_masking_released_goes(legacy):
    listing = [obj(f"{SP}/a.csv"), obj(f"{SP}/b.csv"), obj(f"{SP}/c.mdb")]
    got, result = keys(legacy, listing, is_released=lambda key: key.endswith("a.csv"))
    assert got == [f"{SP}/a.csv", f"{SP}/c.mdb"]  # a .mdb is masked in the conversion
    assert result["held"] == [f"{SP}/b.csv"]


def test_released_reads_the_tags_of_the_masking(legacy):
    assert legacy.released({"masked": "true"})
    assert legacy.released({"triagem": "skipped_no_pii", "regras": "x"})
    assert not legacy.released({})


def test_files_forces_those_keys_past_the_control_and_the_filters(legacy):
    listing = [obj(f"{SP}/a.csv", "e1"), obj(f"{SP}/b.csv", "e1")]
    rows = [row(f"{SP}/a.csv", etag="e1")]
    items, result = legacy.select(
        listing, rows, [DS], forced=[f"{SP}/a.csv", f"{SP}/zzz.csv"], pattern="nada"
    )
    assert [i["key"] for i in items] == [f"{SP}/a.csv"] and items[0]["hashes"] == []
    assert result["errors"] == [f"{SP}/zzz.csv: não está entre os arquivos do canal manual"]


def test_filters_and_limit(legacy):
    listing = [obj(f"{SP}/a{i}.csv", size=i * 2**20) for i in range(1, 5)] + [obj(f"{SP}/x.txt")]
    got, _ = keys(legacy, listing, pattern="a1, a3,x")
    assert got == [f"{SP}/a1.csv", f"{SP}/a3.csv", f"{SP}/x.txt"]
    got, _ = keys(legacy, listing, only_ext="txt")
    assert got == [f"{SP}/x.txt"]
    got, _ = keys(legacy, listing, max_size_mb=2)
    assert got == [f"{SP}/a1.csv", f"{SP}/a2.csv", f"{SP}/x.txt"]
    got, result = keys(legacy, listing, limit=2)
    assert len(got) == 2 and result["left"] == 3


def test_previous_rows_come_from_the_rows_already_read(legacy):
    listing = [obj(f"{GEFUS}/D_2.csv")]
    rows = [
        row(f"{GEFUS}/D_1.csv", n=7, created=T0),
        row(f"{GEFUS}/load_id=20261111T050000Z/D_1.csv", n=9, created=T0 + timedelta(days=1)),
    ]
    [item], _ = legacy.select(listing, rows, [DS])
    assert item["previous_rows"] == 9  # the newest conversion of the dataset


def test_report_is_quiet_on_a_clean_run_fails_on_error_and_only_warns_on_divergent(legacy):
    result = {"keys": ["k1", "k2"], "unchanged": 3, "errors": [], "held": []}
    clean = [
        {"raw_key": "k1", "status": "converted", "structural": "approved"},
        {"raw_key": "k2", "status": "converted", "structural": None},
    ]
    body, failed, notable = legacy.report(result, clean)
    assert not failed and not notable
    assert "approved: 1" in body and "converted: 1" in body

    divergent = [{"raw_key": "k1", "status": "converted", "structural": "divergent"}]
    body, failed, notable = legacy.report(result, divergent)
    assert not failed and notable and "divergent: 1" in body
    _, failed, _ = legacy.report(result, [{"raw_key": "k1", "status": "error"}])
    assert failed
    _, failed, _ = legacy.report(result, clean[:1], lost=1)
    assert failed
    body, failed, notable = legacy.report({**result, "held": ["k3"]}, clean)
    assert not failed and notable and "  k3" in body


# conversion


@pytest.fixture
def tasks(monkeypatch, tmp_path):
    fresh_import(monkeypatch, "conversao.processamento", "conversao", LAKE_TMPDIR=str(tmp_path))
    return fresh_import(monkeypatch, "plugins.datalake.tasks", "plugins")


def test_a_file_without_contract_is_converted_by_the_generic_reader(tasks, tmp_path):
    lake = FakeLake(tmp_path, b"A;B\n1;2\n")
    [rec] = tasks.transform(lake, f"{SP}/a.csv", "e", True, [DS], lambda ds, all_: None)
    assert rec["status"] == "converted" and rec["structural"] is None
    assert lake.sent == {"snh/staging/sharepoint/Pasta/a.parquet": ["a", "b",
                         "_source_file", "_ingested_at", "_source_hash"]}  # fmt: skip


def test_content_already_converted_is_skipped_after_the_download(tasks, tmp_path):
    import hashlib

    content = b"A;B\n1;2\n"
    lake = FakeLake(tmp_path, content)
    md5 = hashlib.md5(content).hexdigest()
    [rec] = tasks.transform(
        lake, f"{SP}/a.csv", "e", True, [DS], lambda ds, all_: None,
        converted=frozenset({(f"{SP}/a.csv", md5)}),
    )  # fmt: skip
    assert rec["status"] == "skipped_already" and not lake.sent


class FakeHook:
    """The S3Hook calls the real Lake makes, over key -> (content, ETag)."""

    def __init__(self, tmp_path, objects):
        self.tmp, self.objects, self.loaded = tmp_path, dict(objects), {}

    def get_key(self, key, bucket):
        content = self.objects[key][0]

        def get(Range):
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            if start >= len(content):  # what S3 answers for an empty object
                raise ClientError({"Error": {"Code": "InvalidRange"}}, "GetObject")
            return {"Body": io.BytesIO(content[start : end + 1])}

        return SimpleNamespace(get=get)

    def head_object(self, key, bucket):
        return {"ETag": f'"{self.objects[key][1]}"'}

    def download_file(self, key, bucket, local_path=None, preserve_file_name=False):
        path = Path(local_path or self.tmp) / Path(key).name
        path.write_bytes(self.objects[key][0])
        return str(path)

    def load_file(self, path, key, bucket_name, replace):
        self.loaded[key] = pq.read_table(path).column_names


def convert(tasks, hook, key, etag):
    lake = tasks.Lake(hook, "b")
    return tasks.transform(lake, key, "e", True, [DS], lambda ds, all_: None, etag=etag)


def test_an_object_rewritten_after_the_listing_is_not_converted(tasks, tmp_path):
    key = f"{SP}/a.csv"
    hook = FakeHook(tmp_path, {key: (b"A;B\n1;2\n", "e2")})  # listed as e1, rewritten since
    [rec] = convert(tasks, hook, key, "e1")
    assert rec["status"] == "error" and "mudou desde a listagem" in rec["error_message"]
    assert not hook.loaded
    [rec] = convert(tasks, hook, key, "e2")  # the next run lists the new version
    assert rec["status"] == "converted" and rec["source_etag"] == "e2" and hook.loaded


@pytest.mark.parametrize("name", ["vazio.csv", "vazio.xlsx"])
def test_an_empty_object_is_final_and_does_not_fail_the_run(legacy, tasks, tmp_path, name):
    key = f"{SP}/{name}"
    hook = FakeHook(tmp_path, {key: (b"", "e1")})
    [rec] = convert(tasks, hook, key, "e1")
    assert rec["status"] == "skipped_no_header" and not hook.loaded
    _, failed, _ = legacy.report({"keys": [key], "unchanged": 0, "errors": [], "held": []}, [rec])
    assert not failed
    items, result = legacy.select([obj(key, "e1", size=0)], [rec], [DS])
    assert not items and result["unchanged"] == 1  # the next run skips it without download


def test_record_keeps_the_etag_when_there_is_one(tasks):
    from tests.test_api_ingestion_fgv import FakeS3

    s3 = FakeS3()
    base = {f: None for f in tasks.STAGING_FIELDS} | {"execution_id": "r", "column_map": {}}
    tasks.record(s3, "b", [base | {"raw_key": "k1", "source_etag": "e1"}])
    tasks.record(s3, "b", [base | {"raw_key": "k2"}])  # API and SFTP records have none
    rows = tasks.read_rows(s3, "b", tasks.CONTROL_PREFIX)
    assert sorted((r["raw_key"], r["source_etag"]) for r in rows) == [("k1", "e1"), ("k2", None)]


def test_an_access_file_goes_unmasked_only_when_asked(monkeypatch, tmp_path):
    proc = fresh_import(
        monkeypatch, "conversao.processamento", "conversao", LAKE_TMPDIR=str(tmp_path)
    )
    masked = []

    def export(src, table, dst):
        with open(dst, "w", encoding="utf-8") as f:
            f.write("NU_CPF,UF\n52998224725,DF\n")

    monkeypatch.setattr(proc, "mdb_disponivel", lambda: True)
    monkeypatch.setattr(proc, "mdb_tabelas", lambda src: ["T"])
    monkeypatch.setattr(proc, "mdb_export_para_csv", export)
    import mascaramento.tabular

    def mask(src, dst, delim, encoding):
        masked.append(src)
        shutil.copyfile(src, dst)
        return [], 1, 0

    monkeypatch.setattr(mascaramento.tabular, "mascarar_csv", mask)
    lake = FakeLake(tmp_path, b"\x00")
    [rec] = proc.processar_objeto(lake, f"{SP}/x.mdb", "e", True, set(), 1000, "skip",
                                  mascarar_mdb=False)  # fmt: skip
    assert rec["status"] == "converted" and not masked
    [rec] = proc.processar_objeto(lake, f"{SP}/x.mdb", "e", True, set(), 1000, "skip")
    assert rec["status"] == "converted" and len(masked) == 1


def test_the_migration_carries_the_etag_of_the_old_staging_log():
    import migrar_controle_para_lake as migracao

    assert "source_etag" in migracao.TABLES["_staging_log"][1]

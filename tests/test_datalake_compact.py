"""compact (#395): junta o controle antigo do lake em um Parquet sem mudar o que o read_rows devolve."""

from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from plugins.datalake import tasks
from tests.test_api_ingestion_fgv import FakeS3

PREFIX = tasks.CONTROL_PREFIX
AGORA = datetime(2026, 12, 14, tzinfo=timezone.utc)
LIMITE = AGORA - timedelta(days=2)


class DatedS3(FakeS3):
    """FakeS3 com LastModified, list_keys(to_datetime=) e delete_objects do S3Hook."""

    def __init__(self):
        super().__init__()
        self.modified: dict[str, datetime] = {}

    def put(self, name, rows, age_days):
        tasks.write_rows(self, "b", PREFIX, "run", name, rows)
        self.modified[tasks.rows_key(PREFIX, "run", name)] = AGORA - timedelta(days=age_days)

    def list_keys(self, bucket, prefix="", to_datetime=None):
        return [
            k
            for k in self.objects
            if k.startswith(prefix)
            and (to_datetime is None or self.modified.get(k, AGORA) <= to_datetime)
        ]

    def delete_objects(self, bucket, keys):
        for k in keys:
            del self.objects[k]


def by_name(rows):
    return sorted(rows, key=lambda r: r["name"])


@pytest.fixture
def s3():
    s3 = DatedS3()
    s3.put("a", [{"name": "a", "n": 1}], age_days=5)
    s3.put("b", [{"name": "b", "n": 2}, {"name": "b2", "n": 3}], age_days=3)
    s3.put("c", [{"name": "c", "n": 4}], age_days=0)  # recente: fica de fora
    return s3


def test_compact_joins_the_old_ones_and_keeps_the_recent(s3):
    before = by_name(tasks.read_rows(s3, "b", PREFIX))
    assert tasks.compact(s3, "b", PREFIX, LIMITE) == (2, 3)
    keys = sorted(s3.objects)
    assert len(keys) == 2
    assert tasks.rows_key(PREFIX, "run", "c") in keys  # o recente continua lá
    assert any(k.startswith(f"{PREFIX}_compactado/") and k.endswith(".parquet") for k in keys)
    assert by_name(tasks.read_rows(s3, "b", PREFIX)) == before  # o read_rows não percebe


def test_compact_again_joins_the_previous_compaction(s3):
    tasks.compact(s3, "b", PREFIX, LIMITE)
    s3.put("d", [{"name": "d", "n": 5}], age_days=4)
    for k in s3.objects:
        s3.modified.setdefault(k, AGORA - timedelta(days=9))  # o compactado já é velho
    assert tasks.compact(s3, "b", PREFIX, LIMITE) == (2, 4)
    assert len(tasks.read_rows(s3, "b", PREFIX)) == 5


def test_compact_keeps_the_columns_that_exist_in_part_of_the_files():
    s3 = DatedS3()
    s3.put("a", [{"name": "a"}], age_days=5)
    s3.put("b", [{"name": "b", "structural": "ok", "source_etag": "e1"}], age_days=5)
    tasks.compact(s3, "b", PREFIX, LIMITE)
    assert by_name(tasks.read_rows(s3, "b", PREFIX)) == [
        {"name": "a", "structural": None, "source_etag": None},
        {"name": "b", "structural": "ok", "source_etag": "e1"},
    ]


def test_compact_with_less_than_two_objects_does_nothing():
    s3 = DatedS3()
    s3.put("a", [{"name": "a"}], age_days=5)
    s3.put("c", [{"name": "c"}], age_days=0)
    before = dict(s3.objects)
    assert tasks.compact(s3, "b", PREFIX, LIMITE) == (0, 0)
    assert s3.objects == before


def test_dry_run_only_counts(s3):
    before = dict(s3.objects)
    assert tasks.compact(s3, "b", PREFIX, LIMITE, dry_run=True) == (2, 3)
    assert s3.objects == before


def test_read_rows_relists_when_the_compaction_runs_during_the_reading(s3):
    before = by_name(tasks.read_rows(s3, "b", PREFIX))
    client, calls = s3.get_conn(), []
    real = client.get_object

    def get_object(Bucket, Key):
        calls.append(Key)
        if len(calls) == 2:  # a compactação grava o compactado e apaga os pequenos no meio
            tasks.compact(s3, "b", PREFIX, LIMITE)
        if Key not in s3.objects:  # o S3 responde NoSuchKey
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return real(Bucket=Bucket, Key=Key)

    client.get_object = get_object
    s3.get_conn = lambda: client
    assert by_name(tasks.read_rows(s3, "b", PREFIX)) == before


def test_read_rows_fails_when_the_control_keeps_changing(s3):
    client = s3.get_conn()

    def gone(Bucket, Key):
        raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")

    client.get_object = gone
    s3.get_conn = lambda: client
    with pytest.raises(RuntimeError, match="controle mudando"):
        tasks.read_rows(s3, "b", PREFIX)


def test_compact_fails_on_types_that_diverge_without_deleting():
    s3 = DatedS3()
    s3.put("a", [{"name": "a", "n": 1}], age_days=5)
    s3.put("b", [{"name": "b", "n": "dois"}], age_days=5)
    before = dict(s3.objects)
    with pytest.raises(Exception):
        tasks.compact(s3, "b", PREFIX, LIMITE)
    assert s3.objects == before


def test_read_rows_still_fails_on_other_errors(s3):
    client = s3.get_conn()

    def boom(Bucket, Key):
        raise ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")

    client.get_object = boom
    s3.get_conn = lambda: client
    with pytest.raises(ClientError):
        tasks.read_rows(s3, "b", PREFIX)

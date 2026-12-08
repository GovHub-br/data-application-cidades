"""Monitor de recursos do extract (plugins/datalake/watch.py)."""

import logging
import time

from plugins.datalake import watch

GB = 1024**3


def _v2(tmp_path, used, limit="max"):
    (tmp_path / "memory.current").write_text(f"{used}\n")
    (tmp_path / "memory.max").write_text(f"{limit}\n")
    (tmp_path / "memory.stat").write_text(f"anon {GB}\nfile {2 * GB}\nfile_dirty {GB // 2}\n")
    (tmp_path / "memory.events").write_text("low 0\nhigh 0\nmax 3\noom 1\noom_kill 1\n")
    return str(tmp_path)


def test_reads_the_cgroup_v2(tmp_path):
    mem = watch.cgroup_memory(_v2(tmp_path, 3 * GB, 4 * GB))
    assert mem == {
        "used": 3 * GB,
        "limit": 4 * GB,
        "anon": GB,
        "cache": 2 * GB,
        "dirty": GB // 2,
        "oom_kill": 1,
    }


def test_a_v2_without_limit_reads_as_none(tmp_path):
    assert watch.cgroup_memory(_v2(tmp_path, GB))["limit"] is None


def test_reads_the_cgroup_v1(tmp_path):
    v1 = tmp_path / "memory"
    v1.mkdir()
    (v1 / "memory.usage_in_bytes").write_text(f"{GB}\n")
    (v1 / "memory.limit_in_bytes").write_text("9223372036854771712\n")  # v1: "sem limite"
    (v1 / "memory.stat").write_text(f"total_rss {GB}\ntotal_cache 0\ntotal_dirty 0\n")
    (v1 / "memory.oom_control").write_text("oom_kill_disable 0\nunder_oom 0\noom_kill 0\n")
    mem = watch.cgroup_memory(str(tmp_path))
    assert mem["used"] == GB and mem["limit"] is None and mem["oom_kill"] == 0


def test_no_cgroup_is_empty(tmp_path):
    assert watch.cgroup_memory(str(tmp_path)) == {}


def test_process_rss_and_mount(tmp_path):
    status = tmp_path / "status"
    status.write_text("Name:\tpython\nVmRSS:\t  2097152 kB\n")
    assert watch.process_rss(str(status)) == 2 * GB
    mounts = tmp_path / "mounts"
    lake = tmp_path / "lake_tmp" / "sftp_ingest_dag"
    lake.mkdir(parents=True)
    mounts.write_text(
        f"overlay / overlay rw 0 0\n10.0.0.5:/pvc-123 {tmp_path / 'lake_tmp'} nfs4 rw 0 0\n"
    )
    assert (
        watch.mount_of(str(lake), str(mounts)) == f"10.0.0.5:/pvc-123 {tmp_path / 'lake_tmp'} nfs4"
    )


def test_line_shows_the_stage_memory_and_disks(tmp_path):
    root = _v2(tmp_path, 3 * GB, 4 * GB)
    status = tmp_path / "status"
    status.write_text("VmRSS:\t1048576 kB\n")
    watch.stage("download de /home/fabrica/GEFUS/CadUnico/X.zip")
    text = watch.line({"lake_tmp": str(tmp_path)}, root=root, status=str(status))
    assert text.startswith("[monitor] etapa: download de /home/fabrica/GEFUS/CadUnico/X.zip")
    assert "memória do processo 1.00 GB" in text and "container 3.00/4.00 GB" in text
    assert "sujo 0.50" in text and "oom_kill 1" in text and "lake_tmp livre" in text


def test_an_unreadable_disk_does_not_break_the_line(tmp_path):
    assert "x ilegível" in watch.line({"x": str(tmp_path / "nao-existe")}, root=str(tmp_path))


def test_the_watch_logs_while_the_block_runs(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    with watch.ResourceWatch({"tmp": str(tmp_path)}, every=0.05):
        time.sleep(0.3)
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[monitor] etapa")]
    assert len(lines) >= 4  # início, várias da thread, fim
    assert any("em " in r.getMessage() for r in caplog.records)  # a montagem, uma vez

"""Monitor de recursos do worker: escreve no log da task, a cada N segundos, a memória e o
disco do pod e a etapa em andamento.

O pod do `extract` morria sem erro no CadÚnico (07 e 08/12) e, sem acesso ao Kubernetes, não
dava para saber se era memória, disco efêmero ou o PVC. O log da task sobrevive à morte do
pod: as últimas linhas do monitor mostram o que encostou no limite.

Lê o cgroup do container (v2 e v1) e o /proc; fora do Linux, só o disco aparece.
"""

from __future__ import annotations

import logging
import os
import shutil
import threading
from pathlib import Path
from typing import Optional

GB = 1024**3
_stage = {"text": "início"}


def stage(text: str) -> None:
    """Etapa em andamento, mostrada na próxima linha do monitor."""
    _stage["text"] = text


def _read(path: Path) -> Optional[str]:
    try:
        return path.read_text().strip()
    except OSError:
        return None


def _number(text: Optional[str]) -> Optional[int]:
    return int(text) if text and text.isdigit() else None  # "max" (sem limite) vira None


def _stat(text: Optional[str]) -> dict:
    out = {}
    for line in (text or "").splitlines():
        key, _, value = line.partition(" ")
        if value.strip().isdigit():
            out[key] = int(value)
    return out


def cgroup_memory(root: str = "/sys/fs/cgroup") -> dict:
    """Uso, limite e composição da memória do container, em bytes (None se não houver)."""
    base = Path(root)
    if (base / "memory.current").exists():  # cgroup v2
        stat = _stat(_read(base / "memory.stat"))
        return {
            "used": _number(_read(base / "memory.current")),
            "limit": _number(_read(base / "memory.max")),
            "anon": stat.get("anon"),
            "cache": stat.get("file"),
            "dirty": stat.get("file_dirty"),
            "oom_kill": _stat(_read(base / "memory.events")).get("oom_kill"),
        }
    v1 = base / "memory"
    if (v1 / "memory.usage_in_bytes").exists():  # cgroup v1
        stat = _stat(_read(v1 / "memory.stat"))
        limit = _number(_read(v1 / "memory.limit_in_bytes"))
        return {
            "used": _number(_read(v1 / "memory.usage_in_bytes")),
            "limit": limit if limit and limit < 1 << 60 else None,  # v1: "sem limite" é enorme
            "anon": stat.get("total_rss", stat.get("rss")),
            "cache": stat.get("total_cache", stat.get("cache")),
            "dirty": stat.get("total_dirty", stat.get("dirty")),
            "oom_kill": _stat(_read(v1 / "memory.oom_control")).get("oom_kill"),
        }
    return {}


def process_rss(status: str = "/proc/self/status") -> Optional[int]:
    for line in (_read(Path(status)) or "").splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    return None


def mount_of(path: str, mounts: str = "/proc/mounts") -> Optional[str]:
    """'<dispositivo> <ponto> <tipo>' da montagem que contém `path` (PVC de rede, emptyDir...)."""
    real, best = os.path.realpath(path), None
    for line in (_read(Path(mounts)) or "").splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        point = parts[1]
        if (real == point or real.startswith(point.rstrip("/") + "/")) and (
            best is None or len(point) > len(best[1])
        ):
            best = parts
    return " ".join(best[:3]) if best else None


def _gb(value: Optional[int]) -> str:
    return "?" if value is None else f"{value / GB:.2f}"


def line(disks: dict, root: str = "/sys/fs/cgroup", status: str = "/proc/self/status") -> str:
    mem = cgroup_memory(root)
    parts = [f"etapa: {_stage['text']}", f"memória do processo {_gb(process_rss(status))} GB"]
    if mem:
        used = _gb(mem["used"])
        total = (
            f"{used} GB, sem limite" if mem["limit"] is None else f"{used}/{_gb(mem['limit'])} GB"
        )
        parts.append(
            f"container {total} "
            f"(anon {_gb(mem['anon'])}, cache {_gb(mem['cache'])}, sujo {_gb(mem['dirty'])}, "
            f"oom_kill {mem['oom_kill'] if mem['oom_kill'] is not None else '?'})"
        )
    for name, path in disks.items():
        try:
            usage = shutil.disk_usage(path)
        except OSError as error:
            parts.append(f"{name} ilegível ({error})")
            continue
        parts.append(f"{name} livre {_gb(usage.free)}/{_gb(usage.total)} GB")
    return "[monitor] " + " | ".join(parts)


class ResourceWatch:
    """`with ResourceWatch({"lake_tmp": tmpdir, "/": "/"}):` registra uma linha a cada
    `every` segundos, numa thread daemon, até o fim do bloco."""

    def __init__(self, disks: dict, every: float = 30):
        self.disks, self.every = disks, every
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="resource-watch", daemon=True)

    def _run(self) -> None:
        while not self._stop.wait(self.every):
            try:
                logging.info(line(self.disks))
            except Exception as error:  # noqa: BLE001 — o monitor nunca derruba a task
                logging.warning("[monitor] falhou: %s", error)

    def __enter__(self) -> "ResourceWatch":
        for name, path in self.disks.items():
            logging.info("[monitor] %s em %s", name, mount_of(path) or "montagem desconhecida")
        logging.info(line(self.disks))
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        logging.info(line(self.disks))

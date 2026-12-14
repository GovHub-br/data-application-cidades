"""A ingestão do OpenMetadata espera e repete a chamada quando o roteador de HMG responde 429."""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Iterator

import pytest

pytest.importorskip("metadata.ingestion.ometa.client")

from metadata.ingestion.ometa.client import REST, ClientConfig, LimitsException  # noqa: E402

from helpers.openmetadata import workflows  # noqa: E402

PAGINA_429 = b"<html><body><h1>429 Too Many Requests</h1></body></html>"


@pytest.fixture
def servidor() -> Iterator[tuple[str, list[int]]]:
    """Servidor local que devolve, em ordem, os status da lista; depois, 200."""
    respostas: list[int] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            status = respostas.pop(0) if respostas else 200
            corpo = PAGINA_429 if status == 429 else b'{"ok": true}'
            self.send_response(status)
            self.send_header("Content-Type", "text/html" if status == 429 else "application/json")
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, *args: object) -> None:
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}/api", respostas
    finally:
        httpd.shutdown()


def _cliente(url: str) -> REST:
    return REST(ClientConfig(base_url=url, api_version="v1"))


def test_sem_o_ajuste_429_derruba_na_primeira(servidor: tuple[str, list[int]]) -> None:
    """Retrato do comportamento da biblioteca que motivou o ajuste."""
    url, respostas = servidor
    respostas.extend([429])

    with pytest.raises(LimitsException):
        _cliente(url).get("/dataQuality/testDefinitions/name/x")


def test_429_e_repetido_ate_responder(servidor: tuple[str, list[int]]) -> None:
    url, respostas = servidor
    respostas.extend([429, 429, 429])

    with workflows._repetir_429(espera_segundos=0):
        resposta = _cliente(url).get("/dataQuality/testDefinitions/name/x")

    assert resposta == {"ok": True}
    assert respostas == []


def test_ajuste_vale_so_dentro_do_bloco(servidor: tuple[str, list[int]]) -> None:
    init_original = REST.__init__
    with workflows._repetir_429(espera_segundos=0):
        assert REST.__init__ is not init_original
    assert REST.__init__ is init_original

    url, respostas = servidor
    respostas.extend([429])
    with pytest.raises(LimitsException):
        _cliente(url).get("/x")


def test_504_continua_sendo_repetido() -> None:
    with workflows._repetir_429(espera_segundos=0):
        cliente = _cliente("http://127.0.0.1:1/api")
    assert 504 in cliente._retry_codes
    assert 429 in cliente._retry_codes
    assert 429 not in cliente._limit_codes


def test_ingestao_dbt_roda_em_process() -> None:
    runner = workflows._in_process_runner("ingest", "dbt")
    assert runner is workflows.execute_metadata_workflow_in_process
    assert workflows._in_process_runner("ingest", "superset") is None

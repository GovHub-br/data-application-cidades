"""O cliente S3 da sftp_ingest_dag repete a chamada quando o gateway do lake responde 429."""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import boto3

from dags.snh.data_ingest.sftp.sftp_ingest_dag import LAKE_CLIENT

# bem-formada e sem <Code>: o boto devolve "An error occurred () when calling..."
PAGINA = b"<html><body><h1>429 Too Many Requests</h1></body></html>"


def test_429_do_gateway_e_repetido() -> None:
    respostas = [(429, PAGINA), (200, b"ok")]

    class Gateway(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, corpo = respostas.pop(0)
            self.send_response(status)
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, *args: object) -> None:
            pass

    with HTTPServer(("127.0.0.1", 0), Gateway) as servidor:
        threading.Thread(target=servidor.serve_forever, daemon=True).start()
        cliente = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{servidor.server_port}",
            aws_access_key_id="x",
            aws_secret_access_key="x",  # noqa: S106
            region_name="us-east-1",
            config=LAKE_CLIENT,
        )
        try:
            assert cliente.get_object(Bucket="b", Key="k")["Body"].read() == b"ok"
        finally:
            servidor.shutdown()

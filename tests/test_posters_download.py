"""Проверки скачивания картинок и posters целиком (локальный HTTP-сервер)."""
import io
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError

import pytest
from PIL import Image

from kodik_pipeline import posters


def _jpeg() -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (40, 60), "red").save(buf, "JPEG")
    return buf.getvalue()


@pytest.fixture()
def server(monkeypatch):
    hits: dict[str, int] = {}
    good = _jpeg()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits[self.path] = hits.get(self.path, 0) + 1
            code, ctype, body = 200, "image/jpeg", good
            if self.path == "/404":
                code = 404
            elif self.path == "/flaky" and hits[self.path] == 1:
                code = 503
            elif self.path == "/broken":
                body = good[:100]
            elif self.path == "/html":
                ctype, body = "text/html", b"<html>"
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    monkeypatch.setattr(posters.time, "sleep", lambda _: None)
    yield f"http://127.0.0.1:{httpd.server_port}", hits
    httpd.shutdown()


def test_download_ok_and_temporary_error_is_retried(server):
    base, hits = server
    assert posters.download_image(f"{base}/flaky")[1:] == ("image/jpeg", 40, 60)
    assert hits["/flaky"] == 2


def test_404_is_not_retried(server):
    base, hits = server
    with pytest.raises(HTTPError):
        posters.download_image(f"{base}/404")
    assert hits["/404"] == 1


@pytest.mark.parametrize("path", ["/broken", "/html"])
def test_bad_content_is_rejected(server, path):
    with pytest.raises(ValueError):
        posters.download_image(server[0] + path)

import io

import pytest

from pipeline.infrastructure.providers.kodik import client


def test_api_error_is_not_an_empty_catalog(monkeypatch):
    monkeypatch.setattr(client.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b'{"error": "bad token"}'))
    with pytest.raises(RuntimeError, match="bad token"):
        client.request_url("https://example.invalid", timeout=1, retries=3)


def test_dropped_connection_is_retried(monkeypatch):
    calls = []

    def urlopen(*a, **k):
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionResetError("reset")
        return io.BytesIO(b'{"results": []}')

    monkeypatch.setattr(client.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(client.time, "sleep", lambda *_: None)
    assert client.request_url("https://example.invalid", timeout=1, retries=3) == {"results": []}
    assert len(calls) == 2

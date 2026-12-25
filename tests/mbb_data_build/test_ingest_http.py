"""``_http_get_bytes``: 404 is absent; transient failures retry with a capped backoff; the rest raise."""

import pytest
import requests
from mbb_data_build import ingest


class Resp:
    def __init__(self, status=200, body=b"x", headers=None, text=""):
        self.status_code, self.content, self.headers = status, body, headers or {}
        self.text = text or body.decode("utf-8", "ignore")


@pytest.fixture
def net(monkeypatch):
    """Scripted responses (a Resp or an exception per call); records the sleeps."""
    calls, sleeps, script = [], [], []

    def get(url, **kw):
        calls.append(url)
        r = script.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(ingest, "_sleep", sleeps.append)
    monkeypatch.setattr(ingest, "_throttle_extra_used", 0)
    monkeypatch.delenv("HOOPR_MBB_HTTP_ATTEMPTS", raising=False)
    return calls, sleeps, script


def test_a_404_is_absent_and_not_retried(net):
    calls, sleeps, script = net
    script.append(Resp(404))
    assert ingest._http_get_bytes("https://x/y") is None
    assert len(calls) == 1 and sleeps == []


@pytest.mark.parametrize("bad", [Resp(503), Resp(500), Resp(429), requests.ConnectionError("reset"),
                                 requests.exceptions.ChunkedEncodingError("cut"),
                                 Resp(200, b"ab", {"Content-Length": "9"})])  # fmt: skip
def test_a_transient_failure_is_retried_then_succeeds(net, bad):
    calls, sleeps, script = net
    script.extend([bad, Resp(200, b"ok")])
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert len(calls) == 2 and len(sleeps) == 1


def test_a_rate_limit_403_is_retried(net):
    calls, sleeps, script = net
    script.extend([Resp(403, headers={"X-RateLimit-Remaining": "0"}), Resp(200, b"ok")])
    assert ingest._http_get_bytes("https://x/y") == b"ok"


def test_a_plain_403_raises_at_once(net):
    calls, sleeps, script = net
    script.append(Resp(403, text="Forbidden"))
    with pytest.raises(ingest.RawFetchError, match="HTTP 403.*not retried"):
        ingest._http_get_bytes("https://x/y")
    assert len(calls) == 1 and sleeps == []


def test_exhausted_retries_raise_not_none(net, monkeypatch):
    calls, sleeps, script = net
    monkeypatch.setenv("HOOPR_MBB_HTTP_ATTEMPTS", "3")
    script.extend([Resp(502)] * 3)
    with pytest.raises(ingest.RawFetchError, match="HTTP 502 after 3 attempts"):
        ingest._http_get_bytes("https://x/y")
    assert len(calls) == 3 and sleeps == [1.0, 2.0]  # backoff doubles, no sleep after the last


def test_retry_after_is_honoured_but_capped(net):
    calls, sleeps, script = net
    script.extend([Resp(429, headers={"Retry-After": "7"}), Resp(429, headers={"Retry-After": "99999"}), Resp(200)])
    ingest._http_get_bytes("https://x/y")
    assert 7.0 <= sleeps[0] <= 7.5 and 120.0 <= sleeps[1] <= 121.0  # plus jitter


def test_a_throttled_read_outlasts_five_429s(net):
    calls, sleeps, script = net
    script.extend([Resp(429)] * 7 + [Resp(200, b"ok")])
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert len(calls) == 8
    assert all(b <= s <= 1.5 * b for s, b in zip(sleeps, [1, 2, 4, 8, 16, 30, 30], strict=True))


def test_a_throttled_read_still_fails_in_the_end(net):
    calls, _, script = net
    script.extend([Resp(429)] * ingest._THROTTLE_ATTEMPTS)
    with pytest.raises(ingest.RawFetchError, match="HTTP 429 after 10 attempts"):
        ingest._http_get_bytes("https://x/y")


def test_a_server_error_does_not_get_the_throttled_attempts(net):
    calls, _, script = net
    script.extend([Resp(502)] * 5)
    with pytest.raises(ingest.RawFetchError, match="HTTP 502 after 5 attempts"):
        ingest._http_get_bytes("https://x/y")


def test_the_throttle_budget_bounds_a_full_block(net, monkeypatch):
    calls, _, script = net
    monkeypatch.setattr(ingest, "_throttle_extra_used", ingest._THROTTLE_EXTRA_BUDGET - 1)
    script.extend([Resp(429)] * 20)
    for expected in (6, 11):
        with pytest.raises(ingest.RawFetchError, match="HTTP 429"):
            ingest._http_get_bytes("https://x/y")
        assert len(calls) == expected


def test_the_backoff_is_capped(net, monkeypatch):
    calls, sleeps, script = net
    monkeypatch.setenv("HOOPR_MBB_HTTP_ATTEMPTS", "9")
    script.extend([Resp(500)] * 9)
    with pytest.raises(ingest.RawFetchError):
        ingest._http_get_bytes("https://x/y")
    assert max(sleeps) == 30.0


def test_read_final_raises_on_a_failed_read_and_returns_none_on_404(net, monkeypatch, tmp_path):
    calls, sleeps, script = net
    monkeypatch.setenv("HOOPR_MBB_CACHE", str(tmp_path / "cache"))
    script.append(Resp(404))
    assert ingest.read_final(1, raw_root="https://raw.example/x") is None
    monkeypatch.setenv("HOOPR_MBB_HTTP_ATTEMPTS", "1")
    script.append(Resp(503))
    with pytest.raises(ingest.RawFetchError):
        ingest.read_final(2, raw_root="https://raw.example/x")


@pytest.mark.parametrize("enc", ["gzip", "br", "deflate"])
def test_a_compressed_200_is_not_read_as_truncated(net, enc):
    """Content-Length counts the encoded bytes; ``resp.content`` is decoded, so they differ."""
    calls, sleeps, script = net
    script.append(Resp(200, b'{"decoded": "and longer"}', {"Content-Length": "9", "Content-Encoding": enc}))
    assert ingest._http_get_bytes("https://x/y") == b'{"decoded": "and longer"}'
    assert len(calls) == 1 and sleeps == []


def test_an_identity_200_shorter_than_its_length_still_retries(net):
    calls, sleeps, script = net
    script.extend([Resp(200, b"ab", {"Content-Length": "9", "Content-Encoding": "identity"}), Resp(200, b"ok")])
    assert ingest._http_get_bytes("https://x/y") == b"ok"
    assert len(calls) == 2 and len(sleeps) == 1


def test_an_http_payload_that_is_not_utf8_raises_and_is_not_cached(monkeypatch, tmp_path):
    """The build counts the UnicodeDecodeError as a per-game read failure (--skip-games can excuse it)."""
    monkeypatch.setenv("HOOPR_MBB_CACHE", str(tmp_path / "cache"))
    monkeypatch.setattr(ingest, "_http_get_bytes", lambda url: '{"name": "José'.encode()[:-1])
    with pytest.raises(UnicodeDecodeError):
        ingest.read_final(1, raw_root="https://example.invalid")
    assert not list((tmp_path / "cache").rglob("*.json"))

"""fetch.py — bounded ZIP streaming, byte budget and retry/backoff, fully offline (synthetic in-memory ZIPs)."""

import io
import zipfile

import httpx
import pytest

from kyb import fetch


def _zip_bytes(lines: list[str], name: str = "SYNTHETIC.CSV") -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, "\n".join(lines) + "\n")
    return buf.getvalue()


def _chunks(b: bytes, n: int = 1024):
    return (b[i : i + n] for i in range(0, len(b), n))


LINES = [f'"{i:08d}";"SYNTH {i}"' for i in range(20_000)]


def test_stream_full_entry():
    e = fetch._consume(_chunks(_zip_bytes(LINES)), None, max_compressed=None)
    assert e.name == "SYNTHETIC.CSV" and e.complete and e.lines[0] == LINES[0].encode() and len(e.lines) == 20_000


def test_stream_stops_on_sorted_key():
    e = fetch._consume(_chunks(_zip_bytes(LINES)), lambda ln: ln[1:9] > b"00000099", max_compressed=None)
    assert len(e.lines) == 100 and not e.complete


def test_stream_bounded_by_compressed_bytes_never_returns_partial_lines():
    z = _zip_bytes(LINES)
    e = fetch._consume(_chunks(z, 4096), None, max_compressed=len(z) // 4)
    assert 0 < len(e.lines) < 20_000
    assert all(ln.startswith(b'"') and ln.endswith(b'"') for ln in e.lines)
    assert e.lines == [s.encode() for s in LINES[: len(e.lines)]]


def test_truncated_prefix_drops_partial_tail():
    z = _zip_bytes(LINES)
    e = fetch._consume(iter([z[: len(z) // 3]]), None, max_compressed=None)
    assert e.lines == [s.encode() for s in LINES[: len(e.lines)]] and not e.complete


def test_budget_meter():
    m = fetch.DownloadMeter(budget=100)
    m.add("u", 60)
    m.add("u", 0, cached=True)
    with pytest.raises(fetch.BudgetExceeded):
        m.add("u", 41)


def test_retries_with_backoff(monkeypatch):
    sleeps, calls = [], {"n": 0}
    monkeypatch.setattr(fetch.time, "sleep", sleeps.append)

    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise httpx.ReadTimeout("synthetic timeout")
        return "ok"

    assert fetch.with_retries(flaky, what="t") == "ok"
    assert sleeps == [2.0, 4.0]


def test_no_retry_on_4xx(monkeypatch):
    monkeypatch.setattr(fetch.time, "sleep", lambda s: None)
    req = httpx.Request("GET", "https://example.invalid")
    resp = httpx.Response(404, request=req)

    def nope():
        raise httpx.HTTPStatusError("404", request=req, response=resp)

    with pytest.raises(httpx.HTTPStatusError):
        fetch.with_retries(nope, what="t")

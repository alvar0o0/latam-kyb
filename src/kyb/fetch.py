"""HTTP fetching for official open-data sources: retries + exponential backoff, cache, byte budget,
and bounded streaming of the first entry of remote ZIPs (no full download of multi-GB dumps).
"""

from __future__ import annotations

import json
import logging
import struct
import threading
import time
import zlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import httpx

log = logging.getLogger("kyb.fetch")

USER_AGENT = "latam-kyb/0.1 (open-data KYB research; deterministic ETL)"
RAW_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"
SAMPLE_BUDGET_BYTES = 150_000_000  # 150 MB (decimal)
TIMEOUT = httpx.Timeout(connect=30.0, read=90.0, write=30.0, pool=30.0)


class BudgetExceeded(RuntimeError):
    pass


@dataclass
class DownloadMeter:
    """Counts network bytes for one ingestion run (cache hits cost 0). Thread-safe; also per thread."""

    budget: int | None = SAMPLE_BUDGET_BYTES
    used: int = 0
    events: list[dict] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _local: threading.local = field(default_factory=threading.local, repr=False)

    def local_used(self) -> int:
        """Bytes downloaded by the calling thread (one connector per thread in the pipeline)."""
        return getattr(self._local, "used", 0)

    def add(self, url: str, n: int, cached: bool = False) -> None:
        self._local.used = self.local_used() + n
        with self._lock:
            self.used += n
            self.events.append({"url": url, "bytes": n, "cached": cached, "thread": threading.current_thread().name})
        if self.budget is not None and self.used > self.budget:
            raise BudgetExceeded(f"download budget exceeded: {self.used:,} > {self.budget:,} bytes")


METER = DownloadMeter()


def reset_meter(budget: int | None) -> DownloadMeter:
    global METER
    METER = DownloadMeter(budget=budget)
    return METER


def client() -> httpx.Client:
    return httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT, follow_redirects=True)


def with_retries(fn: Callable[[], object], *, what: str, retries: int = 4, base_delay: float = 2.0) -> object:
    """Exponential backoff (2s, 4s, 8s, 16s) on network errors and 5xx/429."""
    for attempt in range(retries + 1):
        try:
            return fn()
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status is not None and status < 500 and status != 429:
                raise
            if attempt == retries:
                raise
            delay = base_delay * 2**attempt
            log.warning("%s failed (%s: %s); retry %d/%d in %.0fs", what, type(exc).__name__, exc, attempt + 1, retries, delay)
            time.sleep(delay)
    raise AssertionError("unreachable")


def _meta_path(dest: Path) -> Path:
    return dest.with_name(dest.name + ".meta.json")


def read_meta(dest: Path) -> dict:
    mp = _meta_path(dest)
    return json.loads(mp.read_text()) if mp.exists() else {}


def _write_meta(dest: Path, **meta) -> None:
    _meta_path(dest).write_text(json.dumps({**meta, "fetched_at": datetime.now(UTC).isoformat()}, indent=1))


def _still_fresh(url: str, meta: dict) -> bool:
    """Cheap live revalidation: HEAD and compare Last-Modified/Content-Length with the cached copy.

    If the server is unreachable we keep the cached copy (logged) rather than failing the run.
    """
    if meta.get("truncated"):
        return True  # bounded prefix downloads are immutable snapshots by design
    try:
        with client() as c:
            r = c.head(url, timeout=httpx.Timeout(20.0))
        lm, cl = r.headers.get("last-modified"), r.headers.get("content-length")
    except httpx.HTTPError as exc:
        log.warning("HEAD %s failed (%s); using cached copy", url, exc)
        return True
    return (lm, cl) == (meta.get("last_modified"), meta.get("content_length")) or not (lm or cl)


def download(url: str, dest: Path, *, refresh: bool = False, max_bytes: int | None = None) -> Path:
    """Download (whole file, or the first `max_bytes`) into the raw cache. Cache hit = 0 network bytes."""
    if dest.exists() and not refresh and read_meta(dest).get("url") == url and _still_fresh(url, read_meta(dest)):
        METER.add(url, 0, cached=True)
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")

    def attempt() -> dict:
        got = 0
        with client() as c, c.stream("GET", url) as r, tmp.open("wb") as fh:
            r.raise_for_status()
            for chunk in r.iter_bytes(65536):
                fh.write(chunk)
                got += len(chunk)
                if max_bytes and got >= max_bytes:
                    break
        expected = r.headers.get("content-length")
        if not max_bytes and expected and got < int(expected):
            raise httpx.ReadError(f"truncated transfer: {got} of {expected} bytes")
        return {"bytes": got, "content_length": r.headers.get("content-length"), "last_modified": r.headers.get("last-modified")}

    info = with_retries(attempt, what=f"GET {url}")
    METER.add(url, info["bytes"])  # type: ignore[index]
    tmp.replace(dest)
    _write_meta(dest, url=url, truncated=bool(max_bytes and info["bytes"] >= max_bytes), **info)  # type: ignore[arg-type]
    return dest


def get_json(url: str, params: dict | None = None) -> object:
    def attempt() -> httpx.Response:
        with client() as c:
            r = c.get(url, params=params)
            r.raise_for_status()
            return r

    r = with_retries(attempt, what=f"GET {url}")
    METER.add(url, len(r.content))  # type: ignore[union-attr]
    return r.json()  # type: ignore[union-attr]


# ----------------------------------------------------------------------------- bounded ZIP streaming
_LOCAL_HEADER = struct.Struct("<IHHHHHIIIHH")
_LOCAL_SIG = 0x04034B50


@dataclass
class StreamedEntry:
    name: str
    compressed_bytes: int
    lines: list[bytes]
    complete: bool  # True if the whole entry was consumed


class _ZipLineReader:
    """Decompress a raw ZIP local-file entry from a byte-chunk iterator, line by line."""

    def __init__(self, chunks: Iterator[bytes]):
        self._it = iter(chunks)
        self.consumed = 0
        self.eof = False
        buf = b""
        while len(buf) < _LOCAL_HEADER.size:
            buf += self._next()
        sig, _, _flag, method, *_r, nlen, xlen = _LOCAL_HEADER.unpack(buf[: _LOCAL_HEADER.size])
        if sig != _LOCAL_SIG or method != 8:
            raise ValueError(f"unsupported zip stream (sig={sig:#x}, method={method})")
        while len(buf) < _LOCAL_HEADER.size + nlen + xlen:
            buf += self._next()
        self.name = buf[_LOCAL_HEADER.size : _LOCAL_HEADER.size + nlen].decode("cp437")
        self._first = buf[_LOCAL_HEADER.size + nlen + xlen :]

    def _next(self) -> bytes:
        chunk = next(self._it)
        self.consumed += len(chunk)
        return chunk

    def __iter__(self) -> Iterator[bytes]:
        d = zlib.decompressobj(-15)
        pending = d.decompress(self._first)
        while True:
            *lines, pending = pending.split(b"\n")
            yield from lines
            if d.eof:
                self.eof = True
                break
            try:
                pending += d.decompress(self._next())
            except StopIteration:
                break  # truncated prefix: `pending` may be a partial line -> dropped
        if self.eof and pending:
            yield pending


def stream_zip_entry(
    url: str,
    cache: Path,
    *,
    max_compressed: int,
    stop: Callable[[bytes], bool] | None = None,
    offset: int = 0,
    refresh: bool = False,
) -> StreamedEntry:
    """Stream-decompress the ZIP entry starting at `offset` until `stop(line)` or `max_compressed` bytes.

    The downloaded compressed prefix is cached at `cache`, so repeated runs cost 0 network bytes.
    Works because every official ZIP used here stores a deflated first entry at a known offset.
    """
    meta = read_meta(cache)
    use_cache = cache.exists() and not refresh and meta.get("url") == url and meta.get("offset") == offset
    if use_cache:
        METER.add(url, 0, cached=True)
        raw = cache.read_bytes()
        entry = _consume(iter([raw]), stop, max_compressed=None, complete_hint=meta.get("complete", False))
        if "lines" in meta:  # replay exactly what the live run consumed -> deterministic re-runs
            entry.lines = entry.lines[: meta["lines"]]
        return entry

    cache.parent.mkdir(parents=True, exist_ok=True)

    def attempt() -> tuple[StreamedEntry, bytes]:
        captured: list[bytes] = []
        headers = {"Range": f"bytes={offset}-"} if offset else {}
        with client() as c, c.stream("GET", url, headers=headers) as r:
            r.raise_for_status()
            if offset and r.status_code != 206:
                raise ValueError(f"{url}: server ignored Range request (status {r.status_code})")

            def chunks() -> Iterator[bytes]:
                for ch in r.iter_bytes(65536):
                    captured.append(ch)
                    yield ch

            entry = _consume(chunks(), stop, max_compressed=max_compressed)
        return entry, b"".join(captured)

    entry, raw = with_retries(attempt, what=f"STREAM {url}")  # type: ignore[misc]
    METER.add(url, len(raw))
    cache.write_bytes(raw)
    _write_meta(cache, url=url, offset=offset, bytes=len(raw), complete=entry.complete, entry=entry.name, lines=len(entry.lines))
    return entry


def _consume(chunks: Iterator[bytes], stop, *, max_compressed: int | None, complete_hint: bool = False) -> StreamedEntry:
    reader = _ZipLineReader(chunks)
    lines: list[bytes] = []
    for line in reader:
        if stop is not None and lines and stop(line):
            break
        if max_compressed and reader.consumed >= max_compressed:
            break  # current line may straddle the cut; drop it
        lines.append(line.rstrip(b"\r"))
    complete = reader.eof or complete_hint
    return StreamedEntry(name=reader.name, compressed_bytes=reader.consumed, lines=[ln for ln in lines if ln], complete=complete)


def zip_central_directory(url: str, tail_bytes: int = 65536) -> list[dict]:
    """List entries of a remote ZIP via a Range request on its tail (no full download)."""

    def attempt() -> bytes:
        with client() as c:
            r = c.get(url, headers={"Range": f"bytes=-{tail_bytes}"})
            r.raise_for_status()
            if r.status_code != 206:
                raise ValueError("Range not supported")
            return r.content

    tail = with_retries(attempt, what=f"ZIP-CD {url}")
    METER.add(url, len(tail))  # type: ignore[arg-type]
    i = tail.rfind(b"PK\x05\x06")  # type: ignore[union-attr]
    if i < 0:
        raise ValueError("end of central directory not found")
    n, size, _off = struct.unpack("<HII", tail[i + 10 : i + 20])  # type: ignore[index]
    cd = tail[i - size : i]  # type: ignore[index]
    entries, p = [], 0
    for _ in range(n):
        f = struct.unpack("<IHHHHHHIIIHHHHHII", cd[p : p + 46])
        nlen, xlen, clen = f[10], f[11], f[12]
        entries.append({"name": cd[p + 46 : p + 46 + nlen].decode("cp437"), "compressed": f[8], "size": f[9], "offset": f[16]})
        p += 46 + nlen + xlen + clen
    return entries

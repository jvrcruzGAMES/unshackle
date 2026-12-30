"""The aria2 downloader keeps the requests downloader's contract: same events, same files, skip
and resume included, and a fallback to requests when the aria2c binary is missing."""

from __future__ import annotations

import importlib
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from unshackle.core import binaries

dl = importlib.import_module("unshackle.core.downloaders.aria2")

PAYLOAD = bytes(range(256)) * 4096  # 1 MiB per unit; file i serves PAYLOAD * (i + 1)


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        with self.server.lock:
            self.server.hits[self.path] = self.server.hits.get(self.path, 0) + 1
            self.server.current += 1
            self.server.peak = max(self.server.peak, self.server.current)
        try:
            delay = getattr(self.server, "delay", 0.0)
            if delay:
                time.sleep(delay)
            index = int(self.path.strip("/") or 0)
            body = PAYLOAD * (index + 1)
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                start_s, _, end_s = rng[6:].partition("-")
                start = int(start_s) if start_s else 0
                end = min(int(end_s), len(body) - 1) if end_s else len(body) - 1
                chunk = body[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        finally:
            with self.server.lock:
                self.server.current -= 1

    def log_message(self, *args):
        pass


@pytest.fixture
def server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    srv.hits = {}
    srv.lock = threading.Lock()
    srv.current = 0
    srv.peak = 0
    srv.delay = 0.0
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield srv
    srv.shutdown()
    thread.join(timeout=5)


def urls(server, *indices):
    return [f"http://127.0.0.1:{server.server_address[1]}/{i}" for i in indices]


def test_aria2_downloads_every_url(server, tmp_path):
    """Every url lands at its templated save path with the server's bytes, reported as events."""
    events = list(dl.aria2(urls=urls(server, 0, 1, 2, 3), output_dir=tmp_path, filename="{i}.bin"))

    assert events[0] == {"total": 4}
    done = [e for e in events if "file_downloaded" in e]
    assert {e["file_downloaded"].name for e in done} == {"0.bin", "1.bin", "2.bin", "3.bin"}
    for e in done:
        index = int(e["file_downloaded"].stem)
        assert e["written"] == len(PAYLOAD * (index + 1))
        assert e["file_downloaded"].read_bytes() == PAYLOAD * (index + 1)
    assert all(server.hits[f"/{i}"] >= 1 for i in range(4))


def test_aria2_multi_connection(server, tmp_path):
    """One aria2c run opens several connections to the server for the same batch."""
    # a short response delay keeps the parallel connections overlapping long enough to count
    server.delay = 0.05
    list(dl.aria2(urls=urls(server, 3, 4), output_dir=tmp_path, filename="{i}.bin", max_workers=16))
    assert server.peak >= 2, f"aria2c used only {server.peak} concurrent connection(s)"


def test_aria2_skip_indices(server, tmp_path):
    """Skipped indices get no request and count as one advance event each."""
    events = list(
        dl.aria2(urls=urls(server, 0, 1, 2), output_dir=tmp_path, filename="{i}.bin", skip={1})
    )

    assert {"advance": 1} in events
    assert {e["file_downloaded"].name for e in events if "file_downloaded" in e} == {"0.bin", "2.bin"}
    assert "/1" not in server.hits
    assert (tmp_path / "1.bin").exists() is False


def test_aria2_resumes_from_existing_files(server, tmp_path):
    """A file already on disk counts as complete: no request, reported as downloaded; missing ones refetch."""
    links = urls(server, 0, 1)
    list(dl.aria2(urls=links, output_dir=tmp_path, filename="{i}.bin"))
    full = {i: (tmp_path / f"{i}.bin").read_bytes() for i in range(2)}
    hits_after_first = dict(server.hits)
    (tmp_path / "1.bin").unlink()  # simulate an interrupted download

    events = list(dl.aria2(urls=links, output_dir=tmp_path, filename="{i}.bin"))

    assert (tmp_path / "0.bin").read_bytes() == full[0]
    assert (tmp_path / "1.bin").read_bytes() == full[1]
    done = [e for e in events if "file_downloaded" in e]
    assert {e["file_downloaded"].name for e in done} == {"0.bin", "1.bin"}
    # the kept file made no new request; the deleted one was refetched. aria2c opens several
    # connections per file, so counts are compared before/after rather than as absolutes.
    assert server.hits["/0"] == hits_after_first["/0"], "the kept file was fetched again"
    assert server.hits["/1"] > hits_after_first["/1"], "the deleted file was not refetched"


def test_aria2_repairs_empty_files(tmp_path):
    """A 206 reply whose Content-Range total is "*" leaves aria2c a 0-byte file; requests refills it."""

    class StarHandler(_Handler):
        def do_GET(self):
            with self.server.lock:
                self.server.hits[self.path] = self.server.hits.get(self.path, 0) + 1
            body = PAYLOAD
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                start_s, _, end_s = rng[6:].partition("-")
                start = int(start_s) if start_s else 0
                if start >= len(body):
                    # a range starting past the resource: 416 with the full length, which the
                    # requests downloader reads as "the partial is whole" and finalises with
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{len(body)}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                end = min(int(end_s), len(body) - 1) if end_s else len(body) - 1
                chunk = body[start : end + 1]
                # always a 206 whose Content-Range total is "*": aria2 reads it as an empty range
                # and writes a 0-byte file, so the requests repair below must refill it
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{start + len(chunk) - 1}/*")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(206)
                self.send_header("Content-Range", f"bytes 0-{len(body) - 1}/*")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), StarHandler)
    srv.hits = {}
    srv.lock = threading.Lock()
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        link = f"http://127.0.0.1:{srv.server_address[1]}/0"
        events = list(dl.aria2(urls=[link], output_dir=tmp_path, filename="{i}.bin"))
        done = [e for e in events if "file_downloaded" in e]
        assert {e["file_downloaded"].name for e in done} == {"0.bin"}
        assert done[0]["written"] == len(PAYLOAD)
        assert (tmp_path / "0.bin").read_bytes() == PAYLOAD
    finally:
        srv.shutdown()
        thread.join(timeout=5)


def test_aria2_falls_back_to_requests(server, tmp_path, monkeypatch):
    """With no aria2c binary the requests downloader keeps the same contract."""
    monkeypatch.setattr(binaries, "Aria2c", None)
    events = list(dl.aria2(urls=urls(server, 0, 1), output_dir=tmp_path, filename="{i}.bin"))

    assert {e["file_downloaded"].name for e in events if "file_downloaded" in e} == {"0.bin", "1.bin"}
    assert (tmp_path / "0.bin").read_bytes() == PAYLOAD
    assert (tmp_path / "1.bin").read_bytes() == PAYLOAD * 2


def test_aria2_forwards_headers_and_cookies(server, tmp_path):
    """Batch headers and cookies reach aria2c as request headers."""
    from unshackle.core.downloaders import requests as requests_dl

    seen: dict[str, str] = {}

    class HeaderHandler(_Handler):
        def do_GET(self):
            seen["user-agent"] = self.headers.get("User-Agent", "")
            seen["cookie"] = self.headers.get("Cookie", "")
            seen["x-test"] = self.headers.get("X-Test", "")
            super().do_GET()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), HeaderHandler)
    srv.hits = {}
    srv.lock = threading.Lock()
    srv.current = 0
    srv.peak = 0
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        link = f"http://127.0.0.1:{srv.server_address[1]}/0"
        list(
            dl.aria2(
                urls=[link],
                output_dir=tmp_path,
                filename="{i}.bin",
                headers={"X-Test": "yes"},
                cookies={"session": "abc123"},
            )
        )
    finally:
        srv.shutdown()
        thread.join(timeout=5)

    assert seen["x-test"] == "yes"
    assert seen["cookie"] == "session=abc123"
    # aria2c sends its own User-Agent unless overridden; the batch headers must not clobber it
    assert seen["user-agent"]


def test_aria2_speed_limit_flag(server, tmp_path, monkeypatch):
    """A set speed limit reaches aria2c as --max-overall-download-limit, in bytes per second."""
    # the package re-exports a function named `requests`, so resolve the submodule by import
    requests_dl = importlib.import_module("unshackle.core.downloaders.requests")

    captured: list[list[str]] = []
    real_popen = dl.subprocess.Popen

    def recording_popen(cmd, *args, **kwargs):
        captured.append(list(cmd))
        return real_popen(cmd, *args, **kwargs)

    monkeypatch.setattr(dl.subprocess, "Popen", recording_popen)
    monkeypatch.setattr(requests_dl, "speed_limiter", requests_dl.TokenBucket(5_000_000))
    list(dl.aria2(urls=urls(server, 0), output_dir=tmp_path, filename="{i}.bin"))

    assert any("--max-overall-download-limit=5000000" in cmd for cmd in captured)


def test_aria2_single_url_and_str_urls(server, tmp_path):
    """A bare string url and a single dict url download like the requests downloader accepts."""
    port = server.server_address[1]
    events = list(dl.aria2(urls=f"http://127.0.0.1:{port}/2", output_dir=tmp_path, filename="seg{ext}"))
    assert (tmp_path / "seg").exists() or any(
        e["file_downloaded"].name.startswith("seg") for e in events if "file_downloaded" in e
    )

    events = list(
        dl.aria2(
            urls=[{"url": f"http://127.0.0.1:{port}/1", "headers": {"X-Extra": "1"}}],
            output_dir=tmp_path,
            filename="{i}.bin",
        )
    )
    assert any(e["file_downloaded"].name == "0.bin" for e in events if "file_downloaded" in e)
    assert (tmp_path / "0.bin").read_bytes() == PAYLOAD * 2

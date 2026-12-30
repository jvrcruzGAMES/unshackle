"""The aria2 downloader: one aria2c process fetches the whole batch, multi-connection and resumable.

aria2c gives every file several parallel connections (--split / --max-connection-per-server),
runs several files at once (--max-concurrent-downloads) and resumes partially downloaded files
between runs (--continue). This module turns the downloader's URL/header/cookie/proxy contract
into an aria2c input file plus command line, then parses the console output back into the same
status events the requests downloader yields, so every caller of the downloader contract works
unchanged.
"""

from __future__ import annotations

import os
import re
import subprocess  # nosec B404
import tempfile
import time
from collections.abc import Collection, Generator, MutableMapping
from http.cookiejar import CookieJar
from pathlib import Path
from queue import Empty, Queue
from string import Formatter
from threading import Thread
from typing import Any

from unshackle.core import binaries
from unshackle.core.constants import DOWNLOAD_CANCELLED, DownloadCancelled
from unshackle.core.downloaders import requests as requests_dl
from unshackle.core.downloaders.requests import default_max_workers, format_speed, requests
from unshackle.core.utilities import get_extension
from unshackle.core.utils.subprocess import log_tool_run

# aria2c colors its console lines even when piped; strip the escapes before parsing.
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
# "[NOTICE] Download complete: C:/dir/seg0.mp4" — one line per finished file.
COMPLETE_RE = re.compile(r"Download complete:\s*(.+?)\s*$")
# "[ERROR] CUID#7 - Download aborted. URI=..." — collected for the failure report.
ERROR_RE = re.compile(r"\[ERROR\]\s*(.+)")

# aria2c flag budget, scaled from the caller's worker count: -x/-s give each file this many
# parallel connections and -j runs this many files at once. Capped so a large worker count
# does not open hundreds of sockets per batch.
MIN_CONNECTIONS = 4
MAX_CONNECTIONS = 16
MAX_CONCURRENT_FILES = 8

# aria2c's own retry budget, mirroring the requests downloader's attempt/timeout defaults.
CONNECT_TIMEOUT = 10
READ_TIMEOUT = 30
MAX_TRIES = 5
RETRY_WAIT = 2

# Split a file across connections only when each piece is at least this big; the aria2c
# default (20M) would keep typical segment-sized files on a single connection.
MIN_SPLIT_SIZE = "1M"

# How often the batch's aggregate speed is reported while aria2c runs, in seconds.
SPEED_TICK = 1.0

# The queue poll interval while waiting for aria2c console lines, in seconds.
POLL_INTERVAL = 0.5


def aria2(
    urls: str | dict[str, Any] | list[str] | list[dict[str, Any]] | list[str | dict[str, Any]],
    output_dir: Path,
    filename: str,
    headers: MutableMapping[str, str | bytes] | None = None,
    cookies: MutableMapping[str, str] | CookieJar | None = None,
    proxy: str | None = None,
    max_workers: int | None = None,
    session: Any | None = None,
    adaptive: bool = False,
    processes: int = 1,
    index_offset: int = 0,
    index_stride: int = 1,
    skip: Collection[int] = frozenset(),
) -> Generator[dict[str, Any], None, None]:
    """
    Download files with aria2c: one subprocess fetches the whole batch, each file over several
    parallel connections, resuming partial files between runs.

    Yields these download status updates while the segments download:

    - {total: 123} (there are 123 segments to download)
    - {advance: 1} (the downloader finished one segment without fetching it, or skipped one)
    - {downloaded: "10.1 MB/s"} (currently downloading at a rate of 10.1 MB/s)
    - {file_downloaded: Path(...), written: 1024} (download finished, has the save path and size)

    The data is in the same format accepted by rich's progress.update() function. However, the
    `downloaded`, `file_downloaded` and `written` keys are custom and not natively accepted by
    rich progress bars.

    Parameters:
        urls: Web URL(s) to file(s) to download. You can use a dictionary with the key
            "url" for the URI, and other keys for extra arguments to use per-URL.
        output_dir: The folder to save the file into. If the save path's directory does
            not exist then it will be made automatically.
        filename: The filename or filename template to use for each file. The variables
            you can use are `i` for the URL index and `ext` for the URL extension.
        headers: A mapping of HTTP Header Key/Values to use for all downloads.
        cookies: A mapping of Cookie Key/Values or a `CookieJar` to use for all downloads. The
            jar's cookies are flattened into one Cookie header; aria2c does not scope cookies
            per domain the way a requests.Session does.
        proxy: An optional proxy URI to route connections through for all downloads.
        max_workers: The worker count the batch should use. aria2c scales its connection count
            and file concurrency from it (see MIN_CONNECTIONS/MAX_CONCURRENT_FILES).
        session: Accepted for contract compatibility; aria2c is a separate process and cannot
            reuse the session's TLS fingerprint. Headers and cookies still travel via the
            `headers` and `cookies` arguments the pipeline passes alongside it.
        adaptive: Accepted for contract compatibility; aria2c parallelizes inside one process,
            so the adaptive worker controller does not apply.
        processes: Accepted for contract compatibility; ignored, aria2c already runs its own
            parallelism in a subprocess.
        index_offset: Added to each url's enumerate index (after ``index_stride`` scaling)
            when formatting ``filename``.
        index_stride: Multiplies each url's enumerate index before ``index_offset`` is added.
        skip: The indices of the files an earlier step already holds in another form. aria2 makes
            no request for them and counts them as done in one {advance: n}, never as file_downloaded.

    A file already at its computed save path is kept as complete, so a second call picks up where
    the earlier run stopped: completed files are not re-fetched and only the missing or empty ones
    are downloaded by aria2c. Files aria2c leaves empty (a 206 reply whose Content-Range total is
    "*" makes it write nothing) are refetched by the requests downloader.

    When the aria2c binary is not installed, this function falls back to the requests downloader,
    which keeps the same contract.
    """
    if not urls:
        raise ValueError("urls must be provided and not empty")
    elif not isinstance(urls, (str, dict, list)):
        raise TypeError(f"Expected urls to be {str} or {dict} or a list of one of them, not {type(urls)}")

    if not output_dir:
        raise ValueError("output_dir must be provided")
    elif not isinstance(output_dir, Path):
        raise TypeError(f"Expected output_dir to be {Path}, not {type(output_dir)}")

    if not filename:
        raise ValueError("filename must be provided")
    elif not isinstance(filename, str):
        raise TypeError(f"Expected filename to be {str}, not {type(filename)}")

    if not isinstance(headers, (MutableMapping, type(None))):
        raise TypeError(f"Expected headers to be {MutableMapping}, not {type(headers)}")

    if not isinstance(cookies, (MutableMapping, CookieJar, type(None))):
        raise TypeError(f"Expected cookies to be {MutableMapping} or {CookieJar}, not {type(cookies)}")

    if not isinstance(proxy, (str, type(None))):
        raise TypeError(f"Expected proxy to be {str}, not {type(proxy)}")

    if not isinstance(max_workers, (int, type(None))):
        raise TypeError(f"Expected max_workers to be {int}, not {type(max_workers)}")

    if not isinstance(processes, int):
        raise TypeError(f"Expected processes to be {int}, not {type(processes)}")

    binary = binaries.Aria2c
    if binary is None:
        # no aria2c on this machine: the requests downloader keeps the same contract
        yield from requests(
            urls=urls,
            output_dir=output_dir,
            filename=filename,
            headers=headers,
            cookies=cookies,
            proxy=proxy,
            max_workers=max_workers,
            session=session,
            adaptive=adaptive,
            processes=processes,
            index_offset=index_offset,
            index_stride=index_stride,
            skip=skip,
        )
        return

    if not isinstance(urls, list):
        urls = [urls]

    # only resolve each URL's extension when the template actually references {ext}
    needs_ext = any(name == "ext" for _, name, _, _ in Formatter().parse(filename))
    given = len(urls)
    planned: list[tuple[int, str, dict[str, Any], Path]] = []
    for i, url in enumerate(urls):
        index = i * index_stride + index_offset
        if index in skip:
            continue
        entry = url if isinstance(url, dict) else {"url": url}
        save_path = output_dir / filename.format(
            i=index,
            ext=(get_extension(entry["url"]) or "") if needs_ext else "",
        )
        planned.append((index, str(entry["url"]), entry.get("headers") or {}, save_path))

    output_dir.mkdir(parents=True, exist_ok=True)
    yield dict(total=given)
    if given > len(planned):
        yield dict(advance=given - len(planned))
    if not planned:
        return

    # a file already at its save path with bytes is complete: the requests worker reports an
    # existing save_path as downloaded without a request, so mirror that and let aria2c fetch
    # only the missing or empty ones. Empty files go to aria2c, and the repair below refills any
    # it leaves empty (a 206 reply whose Content-Range total is "*" makes it write nothing).
    done: set[int] = set()
    kept, to_download = [], []
    for index, url, extra, save_path in planned:
        if save_path.is_file() and save_path.stat().st_size > 0:
            done.add(index)
            kept.append((index, url, extra, save_path))
        else:
            to_download.append((index, url, extra, save_path))
    for _, _, _, save_path in kept:
        yield dict(file_downloaded=save_path, written=save_path.stat().st_size)
        yield dict(advance=1)
    if not to_download:
        return

    workers = max_workers or default_max_workers()
    connections = min(MAX_CONNECTIONS, max(MIN_CONNECTIONS, workers // 2))
    concurrent = min(MAX_CONCURRENT_FILES, max(1, workers // 4))

    input_path = _write_input_file(output_dir, to_download, headers, cookies)
    cmd = [
        str(binary),
        f"--dir={output_dir}",
        f"--input-file={input_path}",
        f"--max-connection-per-server={connections}",
        f"--split={connections}",
        f"--max-concurrent-downloads={concurrent}",
        "--continue=true",
        "--auto-file-renaming=false",
        "--allow-overwrite=true",
        "--file-allocation=none",
        f"--min-split-size={MIN_SPLIT_SIZE}",
        f"--connect-timeout={CONNECT_TIMEOUT}",
        f"--timeout={READ_TIMEOUT}",
        f"--max-tries={MAX_TRIES}",
        f"--retry-wait={RETRY_WAIT}",
        "--console-log-level=notice",
    ]
    if proxy:
        cmd.append(f"--all-proxy={proxy}")

    # The speed limit the run set (the --speed-limit flag, or the dl: speed_limit config key the
    # flag defaults to) caps the whole batch: aria2c's overall limit takes the same bytes/sec the
    # requests engine's TokenBucket enforces, so both engines obey one configured value. aria2c's
    # K/M/G suffixes are binary, so pass the parsed decimal rate as plain bytes to keep the units
    # identical to the requests engine.
    limiter = requests_dl.speed_limiter
    if limiter is not None:
        cmd.append(f"--max-overall-download-limit={int(limiter.rate)}")

    started = time.monotonic()
    proc = subprocess.Popen(  # nosec B603
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    lines: Queue[str] = Queue()
    pump = Thread(target=_pump, args=(proc.stdout, lines), daemon=True)
    pump.start()

    by_name = {save_path.name: (index, save_path) for index, _, _, save_path in to_download}
    errors: list[str] = []
    last_bytes = 0
    last_tick = started

    def _report(line: str, events: list[dict[str, Any]]) -> None:
        """Turn one console line into a file_downloaded event or a collected error."""
        text = ANSI_RE.sub("", line).strip()
        if (match := COMPLETE_RE.search(text)) and (name := Path(match.group(1)).name) in by_name:
            index, save_path = by_name[name]
            if index not in done:
                size = save_path.stat().st_size if save_path.is_file() else 0
                if size > 0:
                    # a 206 reply whose Content-Range total is "*" can leave a 0-byte file that aria2c
                    # still reports complete, so only count files that actually hold bytes as done; the
                    # empty ones fall through to the requests repair below
                    done.add(index)
                    events.append(dict(file_downloaded=save_path, written=size))
        elif match := ERROR_RE.search(text):
            errors.append(match.group(1))

    try:
        while True:
            try:
                line = lines.get(timeout=POLL_INTERVAL)
            except Empty:
                line = None
            if line is not None:
                events: list[dict[str, Any]] = []
                _report(line, events)
                if events:
                    yield from events
                continue
            if DOWNLOAD_CANCELLED.is_set():
                proc.kill()
                raise DownloadCancelled()
            if proc.poll() is not None:
                pump.join(timeout=5)
                while not lines.empty():
                    events = []
                    _report(lines.get_nowait(), events)
                    if events:
                        yield from events
                break
            now = time.monotonic()
            if now - last_tick >= SPEED_TICK:
                current = sum(path.stat().st_size for _, path in by_name.values() if path.is_file())
                rate = (current - last_bytes) / (now - last_tick)
                last_bytes, last_tick = current, now
                if rate > 0:
                    yield dict(downloaded=format_speed(rate))
        returncode = proc.wait()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        input_path.unlink(missing_ok=True)

    # files aria2c finished may lack their NOTICE line (e.g. a quieter log level); trust the disk
    for index, _, _, save_path in planned:
        if index not in done and save_path.is_file() and save_path.stat().st_size > 0:
            done.add(index)
            yield dict(file_downloaded=save_path, written=save_path.stat().st_size)

    missing = [str(save_path.name) for index, _, _, save_path in planned if index not in done]
    log_tool_run(
        "aria2c",
        binary,
        returncode,
        duration_ms=(time.monotonic() - started) * 1000,
        handled=not missing,
        url_count=len(planned),
        connections=connections,
        concurrent_files=concurrent,
        downloader="aria2",
    )
    if missing:
        # aria2c left some files missing or empty. Two cases reach here: a server answering a ranged
        # GET with 206 and "Content-Range: bytes X-Y/*" (aria2 reads the "*" total as an empty range
        # and writes nothing), and a plain HTTP status failure (404, 500, ...) that aborts the
        # download. Re-fetch just those with the requests downloader, which honours ranged responses
        # and raises requests.HTTPError on status failures. The files aria2c already completed go
        # back in as skip so requests does not download them a second time.
        # the requests worker treats any existing save_path as complete, so remove the empty files
        # aria2c left first or requests would keep them and never refill them
        for _, _, _, save_path in planned:
            if save_path.is_file() and save_path.stat().st_size == 0:
                save_path.unlink(missing_ok=True)
        completed = {index for index, _, _, save_path in planned if index in done}
        for event in requests(
            urls=urls,
            output_dir=output_dir,
            filename=filename,
            headers=headers,
            cookies=cookies,
            proxy=proxy,
            max_workers=max_workers,
            session=session,
            adaptive=adaptive,
            processes=processes,
            index_offset=index_offset,
            index_stride=index_stride,
            skip=frozenset(skip) | completed,
        ):
            if "file_downloaded" in event or "downloaded" in event:
                yield event


def _pump(stream: Any, sink: Queue) -> None:
    """Copy aria2c's console output into a queue; the main loop polls the process for exit."""
    for line in stream:
        sink.put(line)


def _write_input_file(
    output_dir: Path,
    planned: list[tuple[int, str, dict[str, Any], Path]],
    headers: MutableMapping[str, str | bytes] | None,
    cookies: MutableMapping[str, str] | CookieJar | None,
) -> Path:
    """Write the aria2c input file: one URL per download with its out= name and header lines.

    Written as UTF-8 with LF endings and no BOM; aria2c misreads a BOM as part of the first URL.
    """
    fd, name = tempfile.mkstemp(prefix=".unshackle-aria2-", suffix=".txt", dir=output_dir)
    input_path = Path(name)
    base_headers = {str(key): _header_value(value) for key, value in (headers or {}).items()}
    cookie_value = _cookie_value(cookies)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as out:
        for _, url, extra, save_path in planned:
            out.write(f"{url}\n")
            out.write(f"  out={save_path.name}\n")
            merged = dict(base_headers)
            for key, value in extra.items():
                merged[str(key)] = _header_value(value)
            if cookie_value:
                for key in list(merged):
                    if key.lower() == "cookie":
                        cookie_value = f"{merged.pop(key)}; {cookie_value}"
                        break
                merged["Cookie"] = cookie_value
            for key, value in merged.items():
                out.write(f"  header={key}: {value}\n")
    return input_path


def _header_value(value: str | bytes) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def _cookie_value(cookies: MutableMapping[str, str] | CookieJar | None) -> str | None:
    """Flatten a cookie mapping or jar into one Cookie header value for aria2c."""
    if not cookies:
        return None
    if isinstance(cookies, CookieJar):
        pairs = [f"{cookie.name}={cookie.value}" for cookie in cookies]
    else:
        pairs = [f"{name}={value}" for name, value in cookies.items()]
    return "; ".join(pairs) if pairs else None

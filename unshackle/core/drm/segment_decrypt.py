from __future__ import annotations

import contextlib
import hashlib
import multiprocessing
import multiprocessing.connection
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import FIRST_EXCEPTION, Future, ProcessPoolExecutor, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any

from unshackle.core import binaries
from unshackle.core.config import config
from unshackle.core.constants import DOWNLOAD_CANCELLED, DownloadCancelled
from unshackle.core.drm import CustomDRM, real_kids
from unshackle.core.drm.clearkey_cenc import ClearKeyCENC
from unshackle.core.drm.decrypters import shaka_decrypt
from unshackle.core.drm.key_args import _hex, shaka_keys_for
from unshackle.core.drm.playready import PlayReady
from unshackle.core.drm.sample_aes import SampleAES
from unshackle.core.drm.verify import kidless_track_kids
from unshackle.core.drm.widevine import Widevine
from unshackle.core.remote_protocol import APIErrorCode, coded

SEGMENT_DRM_T = Widevine | PlayReady | ClearKeyCENC

MAX_WORKERS = 16


def can_use(drm: Any, decryption: str, init: bytes | None = None) -> bool:
    """Whether unshackle can decrypt a track's segments one by one as they download.

    A track whose ``init`` the decrypters cannot key goes to the whole-file decrypt, which runs the same
    decrypter. So does a track whose DRM names a KID with no content key, as only that decrypt can license
    a KID the file uses. A plugin DRM that decrypts per segment always can: it needs neither a tool nor an
    init segment. SAMPLE-AES can under ``decrypt_segments``, with no tool. Either CENC decrypter works —
    mp4decrypt (the restored default) or shaka-packager — so the ``decryption`` value only names it.
    """
    if isinstance(drm, CustomDRM):
        return drm.plugin.mode == "segment"
    if isinstance(drm, SampleAES):
        return config.decrypt_segments
    return (
        isinstance(drm, (Widevine, PlayReady, ClearKeyCENC))
        and config.decrypt_segments
        and (bool(binaries.Mp4decrypt) or bool(binaries.ShakaPackager))
        and not (init and set(kidless_track_kids(init).values()) - set(drm.content_keys))
        and set(getattr(drm, "kids", None) or []) <= set(drm.content_keys)
    )


class SegmentPool:
    """Decrypts segments on a thread pool as they arrive; a subclass decrypts one segment file into another."""

    track_keys: list[str]
    """The KID:KEY pairs that decrypt the segments: a resume reuses a decrypted segment only with the same pairs."""

    def __init__(self, workers: int | None = None, initializer: Callable[[], None] | None = None) -> None:
        self.pool = ThreadPoolExecutor(min(workers or os.cpu_count() or 4, MAX_WORKERS), initializer=initializer)
        self.futures: list[Future] = []

    def submit(self, segment: Path, output: Path) -> Future:
        """Queue one downloaded segment for decryption to output; the future gives output."""
        future = self.pool.submit(self.decrypt_segment, segment, output)
        self.futures.append(future)
        return future

    def decrypt_segment(self, segment: Path, output: Path) -> Path:
        """Decrypt segment to output, then remove segment.

        The output appears only once it is complete, so a segment file and its output never hold the same
        bytes in two states. A segment file that Windows still locks stays; the segment store removes it.
        """
        partial = output.with_name(output.name + ".!dev")
        partial.unlink(missing_ok=True)
        try:
            self.write(segment, partial)
            os.replace(partial, output)
        finally:
            with contextlib.suppress(OSError):
                partial.unlink(missing_ok=True)
        with contextlib.suppress(OSError):
            segment.unlink()
        return output

    def write(self, segment: Path, output: Path) -> None:
        """Write the clear bytes of one segment to output."""
        raise NotImplementedError

    def init_bytes(self) -> bytes:
        """The init segment that heads the clear output."""
        raise NotImplementedError

    def finish(self) -> bytes:
        """Wait for every queued segment, then return the init segment bytes of the clear output."""
        try:
            for future in self.futures:
                future.result()
            return self.init_bytes()
        finally:
            self.close()

    def close(self) -> None:
        """Drop any pending work. Safe to call twice."""
        for future in self.futures:
            future.cancel()
        self.futures.clear()
        self.pool.shutdown(wait=True)


def first_moof(data: bytes) -> int | None:
    """Return the offset of the first top-level ``moof`` box, or None when there is none.

    Walks the top-level boxes of an MP4 by their size field, handling the 64-bit (size 1) and
    size-to-EOF (size 0) forms. Used to strip the init, moov and sidx shaka-packager writes back in
    front of a decrypted fragment, keeping the bare ``moof+mdat``.
    """
    pos = 0
    n = len(data)
    while pos + 8 <= n:
        size = int.from_bytes(data[pos : pos + 4], "big")
        kind = data[pos + 4 : pos + 8]
        if size == 1:
            if pos + 16 > n:
                return None
            size = int.from_bytes(data[pos + 8 : pos + 16], "big")
        elif size == 0:
            size = n - pos
        if size < 8 or pos + size > n:
            return None
        if kind == b"moof":
            return pos
        pos += size
    return None


class SegmentDecrypter(SegmentPool):
    """Decrypts fMP4 segments as they arrive, on a thread pool, with either CENC decrypter.

    The backend comes from ``config.decryption``; when unset, mp4decrypt is the restored default and
    shaka-packager the alternative. mp4decrypt decrypts each bare ``moof+mdat`` segment against the
    track's init segment (``--fragments-info``), which carries the sample-entry encryption info, and
    decrypts the init once so the clear output starts with a clear init. shaka-packager cannot read a
    bare ``moof+mdat`` on its own, so every call prepends the init segment, decrypts the combined file,
    then strips the leading boxes up to the first ``moof`` to keep the bare fragment; the init itself is
    kept unchanged, since shaka-packager skips a file with no samples and the init's ``enc*`` sample
    entries decode fine as they are.
    """

    def __init__(self, drm: SEGMENT_DRM_T, init_data: bytes, work_dir: Path, workers: int | None = None) -> None:
        configured = str(getattr(config, "decryption", "") or "").lower()
        if configured == "shaka" and binaries.ShakaPackager:
            self.backend = "shaka"
        elif binaries.Mp4decrypt:
            self.backend = "mp4decrypt"
        elif binaries.ShakaPackager:
            self.backend = "shaka"
        else:
            raise coded(
                OSError("No CENC decrypter found (need mp4decrypt or shaka-packager)."), APIErrorCode.DRM_ERROR
            )

        self.drm = drm
        self.init_data = init_data
        track_kids = kidless_track_kids(init_data)
        keys = drm.content_keys
        self.key_args = (
            drm.mp4decrypt_key_args(track_kids) if hasattr(drm, "mp4decrypt_key_args") else []
        )  # type: ignore[attr-defined]
        """The mp4decrypt ``--key`` arguments for this track's KIDs (empty for a DRM without them)."""
        self.keys = shaka_keys_for(drm)
        self.track_keys = sorted(
            f"{_hex(kid)}:{_hex(keys[kid])}" for kid in {*real_kids(drm), *track_kids.values()} if kid in keys
        )
        """The KID:KEY pairs of the KIDs this track names: a licence can return keys for other tracks too."""

        work_dir.mkdir(parents=True, exist_ok=True)
        self.work_dir = Path(tempfile.mkdtemp(prefix="segdec-", dir=work_dir))
        self.init_path = self.work_dir / "init.mp4"
        self.init_path.write_bytes(init_data)

        super().__init__(workers)

    @staticmethod
    def run(drm: Any, cmd: list[Any]) -> subprocess.CompletedProcess[str]:
        """Run mp4decrypt with ``drm.key_args`` and ``cmd`` (the input, output paths).

        Raises ``RuntimeError`` on a non-zero exit so a rolling merge keeps the segment and retries.
        """
        full = [str(binaries.Mp4decrypt), *drm.key_args, *[str(c) for c in cmd]]
        p = subprocess.run(full, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if p.returncode != 0:
            raise RuntimeError(
                f"mp4decrypt failed (exit {p.returncode}): {(p.stderr or '').strip()}; command: {' '.join(full)}"
            )
        return p

    def write(self, segment: Path, output: Path) -> None:
        """Write the clear bytes of one segment to output, via the selected decrypter."""
        if self.backend == "shaka":
            self._write_shaka(segment, output)
        else:
            self._write_mp4decrypt(segment, output)

    def _write_mp4decrypt(self, segment: Path, output: Path) -> None:
        """Decrypt one segment with mp4decrypt against the track's init segment."""
        self.run(self, ["--fragments-info", str(self.init_path), str(segment), str(output)])

    def _write_shaka(self, segment: Path, output: Path) -> None:
        """Decrypt one segment with shaka-packager: prepend the init, decrypt, strip back to the moof."""
        combined = self.work_dir / f"{segment.stem}_combined.mp4"
        combined.write_bytes(self.init_path.read_bytes() + segment.read_bytes())
        shaka_decrypt(combined, self.keys)
        data = combined.read_bytes()
        start = first_moof(data)
        if start is None:
            raise coded(
                RuntimeError(f"shaka-packager output for {segment.name} has no moof box"),
                APIErrorCode.DRM_ERROR,
            )
        output.write_bytes(data[start:])

    def init_bytes(self) -> bytes:
        """The clear init segment that heads the output.

        shaka-packager skips a file with no samples, so the init is kept unchanged; mp4decrypt decrypts
        the init once so the clear output starts with a clear init. Either way it is independent of the
        media segments, so a rolling merge can write it at the head of the output before any segment lands.
        """
        if self.backend == "shaka":
            return self.init_data
        output = self.work_dir / "init_clear.mp4"
        try:
            self.run(self, [str(self.init_path), str(output)])
        except RuntimeError:
            return self.init_data
        return output.read_bytes() if output.exists() else self.init_data

    def close(self) -> None:
        """Drop any pending work and remove the temporary files. Safe to call twice."""
        super().close()
        shutil.rmtree(self.work_dir, ignore_errors=True)


class PluginSegmentDecrypter(SegmentPool):
    """Decrypts each segment with the plugin of a DRM in segment mode. The init segment stays as it is."""

    def __init__(self, drm: CustomDRM, init_data: bytes, workers: int | None = None) -> None:
        super().__init__(workers)
        self.drm = drm
        self.init_data = init_data
        self.track_keys = [f"{_hex(drm.kid)}:{_hex(drm.key)}"] if drm.kid and drm.key else []

    def write(self, segment: Path, output: Path) -> None:
        self.drm.decrypt_to(segment, output)

    def init_bytes(self) -> bytes:
        return self.init_data


def block_interrupts() -> None:
    """Start each worker process from a thread that blocks SIGINT, so a worker that is still starting gets no Ctrl+C."""
    if sys.platform != "win32":
        signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT})


def start_worker() -> None:
    """Leave Ctrl+C and Ctrl+Break to the parent, which stops the workers, and end with a parent that ends without that stop."""
    for name in ("SIGINT", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), signal.SIG_IGN)
    if sys.platform != "win32":
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGINT})
    if parent := multiprocessing.parent_process():
        threading.Thread(target=end_with, args=(parent.sentinel,), daemon=True).start()


def end_with(sentinel: int) -> None:
    """End this worker process when the parent process of the ``sentinel`` ends."""
    multiprocessing.connection.wait([sentinel])
    os._exit(1)


class SampleAESDecrypter(SegmentPool):
    """Decrypts SAMPLE-AES segments on worker processes: the cipher is Python, so threads would share one GIL.

    The threads of the pool wait for the workers and run the checks of SampleAES. A segment of the download takes
    the IV at its index in ``ivs``; a keyed span after the download gives its own (``decrypt_span``).
    """

    def __init__(self, workers: int | None = None, drm: SampleAES | None = None, ivs: Sequence[bytes] = ()) -> None:
        cpus = os.cpu_count() or 4
        count = min(workers or cpus, cpus, MAX_WORKERS)
        super().__init__(count, block_interrupts)
        self.procs = ProcessPoolExecutor(
            count, mp_context=multiprocessing.get_context("spawn"), initializer=start_worker
        )
        self.drm = drm
        self.ivs = ivs
        self.track_keys = [f"{drm.key.hex()}:{hashlib.sha256(b''.join(ivs)).hexdigest()}"] if drm else []

    def write(self, segment: Path, output: Path) -> None:
        assert self.drm is not None
        self.drm.decrypt_to(segment, output, self.ivs[int(segment.stem)], self.procs)

    def init_bytes(self) -> bytes:
        return b""

    def decrypt_span(self, drm: SampleAES, files: list[Path], ivs: list[bytes]) -> None:
        """Decrypt each segment file of a keyed span in place with its IV; the first failure or a cancel stops the span.

        The first segment of an unchecked content key decrypts alone, so that its decode check reads that segment. It
        runs on a thread of the pool, which starts a worker with SIGINT blocked.
        """
        first = int(drm.decodes is None)
        if first:
            self.pool.submit(drm.decrypt, files[0], ivs[0], self.procs).result()
        pending = {
            self.pool.submit(drm.decrypt, f, iv, self.procs) for f, iv in zip(files[first:], ivs[first:], strict=True)
        }
        self.futures += pending
        while pending:
            done, pending = wait(pending, timeout=0.25, return_when=FIRST_EXCEPTION)
            for future in done:
                future.result()
            if DOWNLOAD_CANCELLED.is_set():
                raise DownloadCancelled()

    def close(self) -> None:
        """Drop any pending work and stop the worker processes. Safe to call twice."""
        super().close()
        self.procs.shutdown(wait=True, cancel_futures=True)


def make_decrypter(
    drm: Any, init_data: bytes, work_dir: Path, workers: int | None = None, ivs: Sequence[bytes] = ()
) -> SegmentPool:
    """The segment decrypter of a DRM that `can_use` accepts; a SAMPLE-AES segment takes its IV from ``ivs``."""
    if isinstance(drm, SampleAES):
        return SampleAESDecrypter(workers, drm, ivs)
    if isinstance(drm, CustomDRM):
        return PluginSegmentDecrypter(drm, init_data, workers)
    return SegmentDecrypter(drm, init_data, work_dir, workers)

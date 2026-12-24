"""Whole-file CENC decryption shared by Widevine, PlayReady and ClearKeyCENC.

shaka-packager is the primary decrypter; mp4decrypt (Bento4) is the optional fallback for files it
handles less well. ``decrypt_cenc`` picks the backend per file via ``decrypter_for``.
"""

import logging
import subprocess
from collections.abc import Callable
from pathlib import Path
from time import monotonic
from typing import Any

import click

from unshackle.core import binaries
from unshackle.core.config import config
from unshackle.core.drm.key_args import shaka_noise
from unshackle.core.remote_protocol import APIErrorCode, coded
from unshackle.core.utilities import log_event
from unshackle.core.utils.subprocess import ToolFailed

log = logging.getLogger(__name__)


def decrypt_cenc(drm: Any, path: Path, drm_type: str) -> None:
    """Decrypt ``path`` in place using the content keys of ``drm``.

    shaka-packager is the primary decrypter. mp4decrypt is the optional fallback, chosen for files
    it handles less well (a second video layer, or sample offsets not relative to the moof) or when
    ``config.decryption`` names it. ``decrypter_for`` makes that choice per file.
    """
    if not drm.content_keys:
        raise click.ClickException(f"Cannot decrypt the {drm_type} track: no content keys")

    if not path or not path.exists():
        raise ValueError("Tried to decrypt a file that does not exist.")

    from unshackle.core.drm.verify import decrypter_for

    backend = decrypter_for(path)
    tool = "mp4decrypt" if backend == "mp4decrypt" else "shaka-packager"

    log_event(
        "drm_decrypt",
        level="DEBUG",
        message=f"Decrypting {path.name} with {tool}",
        drm_type=drm_type,
        tool=tool,
        file=path.name,
        key_count=len(drm.content_keys),
    )

    decrypt_start = monotonic()
    if backend == "mp4decrypt":
        drm.decrypt_with_mp4decrypt(path)
    else:
        drm.decrypt_with_shaka_packager(path)

    log_event(
        "drm_decrypt_complete",
        level="DEBUG",
        message=f"Decrypted {path.name} with {tool}",
        drm_type=drm_type,
        tool=tool,
        file=path.name,
        duration_ms=round((monotonic() - decrypt_start) * 1000, 1),
        output_size=path.stat().st_size if path.exists() else 0,
    )


def mp4decrypt(path: Path, key_args: Callable[..., list[str]] | list[str]) -> None:
    """Decrypt ``path`` in place with mp4decrypt (Bento4), the fallback decrypter.

    ``key_args`` is either a callable of the track KIDs returning the ``--key`` arguments, or a ready
    list. mp4decrypt writes to a ``<stem>_decrypted`` file that replaces ``path`` on success; on any
    failure the input is kept and the partial output removed.
    """
    if not binaries.Mp4decrypt:
        raise coded(OSError("mp4decrypt executable not found but is required."), APIErrorCode.DRM_ERROR)

    args = list(key_args({}) if callable(key_args) else key_args)
    output = path.with_stem(f"{path.stem}_decrypted")
    output.unlink(missing_ok=True)
    cmd = [str(binaries.Mp4decrypt), *args, str(path), str(output)]

    p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    stderr = p.stderr or ""
    if p.returncode != 0 or "ERROR" in stderr:
        output.unlink(missing_ok=True)
        raise ToolFailed("mp4decrypt", p.returncode or 1, cmd, p.stdout, p.stderr)
    if not output.exists() or output.stat().st_size == 0:
        output.unlink(missing_ok=True)
        raise RuntimeError(f"mp4decrypt produced no output for {path.name}")
    output.replace(path)


def mp4decrypt_or_shaka(drm: Any, path: Path) -> None:
    """Decrypt ``path`` with mp4decrypt; if the file comes back unchanged (still encrypted), retry with shaka.

    mp4decrypt copies a file through untouched when it cannot decrypt it, so an unchanged output means
    the decrypt did not happen and shaka-packager gets the second attempt.
    """
    before = path.read_bytes() if path.exists() else b""
    drm.decrypt_with_mp4decrypt(path)
    after = path.read_bytes() if path.exists() else b""
    if after == before:
        drm.decrypt_with_shaka_packager(path)


def shaka_decrypt(path: Path, keys: str) -> None:
    """Decrypt ``path`` in place with shaka-packager and its ``--keys`` value ``keys``.

    Only a non-zero exit is a failure; its error names the last non-noise log lines.
    A track that shaka-packager skips because it has no samples leaves ``path`` as it is.
    """
    if not binaries.ShakaPackager:
        raise coded(OSError("Shaka Packager executable not found but is required."), APIErrorCode.DRM_ERROR)

    output_path = path.with_stem(f"{path.stem}_decrypted")
    config.directories.temp.mkdir(parents=True, exist_ok=True)
    arguments: list[str | Path] = [
        f"input={path},stream=0,output={output_path},output_format=MP4",
        "--enable_raw_key_decryption",
        "--keys",
        keys,
        "--use_fake_clock_for_muxer",
        "--temp_dir",
        config.directories.temp,
    ]

    cmd = [binaries.ShakaPackager, *arguments]
    p = subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    stream_skipped = False
    shaka_log_buffer = ""
    assert p.stderr is not None
    for line in iter(p.stderr.readline, ""):
        line = line.strip()
        if not line:
            continue
        if "Skip stream" in line:
            stream_skipped = True
        if shaka_noise(line):
            continue
        shaka_log_buffer += f"{line}\n"

    p.wait()

    if p.returncode == 0xC000013A:  # STATUS_CONTROL_C_EXIT
        raise KeyboardInterrupt()
    if p.returncode != 0:
        raise coded(ToolFailed("shaka-packager", p.returncode, cmd, stderr=shaka_log_buffer), APIErrorCode.DRM_ERROR)

    if stream_skipped:
        log.warning(f"shaka-packager found no samples in {path.name}, kept the file as it is")
        output_path.unlink(missing_ok=True)
    else:
        output_path.replace(path)

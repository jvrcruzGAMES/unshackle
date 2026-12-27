"""The MCP download worker: one detached per-job process the `unshackle mcp` server spawns.

The MCP server itself never downloads. ``download_title`` (and ``import_export``) register a job in a
durable on-disk store — one JSON file per job under ``<cache>/mcp-jobs/`` — and spawn a separate
worker process that runs exactly one download and reports its progress back into that same file.

Why a file-based store and detached processes (the IPC choice):

- **Durable:** the job state lives on disk, not in the server's memory. An MCP restart (or crash)
  loses nothing: the new server re-reads the store and keeps reporting the same jobs, while the
  workers — spawned detached (``DETACHED_PROCESS``/``CREATE_NEW_PROCESS_GROUP``/
  ``CREATE_BREAKAWAY_FROM_JOB`` on Windows, ``start_new_session`` on POSIX) — outlive the server
  that spawned them and keep writing progress.
- **Concurrent:** one worker process per job, each writing only its own file, so downloads run
  side by side with no shared queue, no manager process and no cross-process locking. The atomic
  replace in :func:`unshackle.core.api.job_channel.write_json` (already used by the REST API's
  workers) makes each write safe against a concurrent reader.
- **Simple and inspectable:** compared with a localhost socket or a ``multiprocessing`` Queue +
  Manager — both of which keep state in memory and die with the MCP process — a per-job JSON file
  needs no server lifecycle, is crash-isolated (one broken job cannot corrupt the store) and can
  be read with any tool.

The wire between server and worker is the job file itself: the server writes the job's request
(params, status ``running``) and reads the worker's updates (status, ``phase``, ``progress``,
``completed_tracks``/``total_tracks``, ``speed``, ``output_files``, final ``result``). Cancellation
is a durable flag: the server sets ``cancel_requested`` in the file; the worker notices it at its
next progress checkpoint, sets the same process-global cancel the CLI's Ctrl+C sets
(:data:`unshackle.core.constants.DOWNLOAD_CANCELLED` / :class:`unshackle.core.constants.RunCancel`)
and stops, writing status ``stopped``.

Entry points:

- ``python -m unshackle.commands.mcp_worker <job_file.json>`` — what the server spawns.
- ``unshackle mcp-worker <job_file.json>`` — the same worker as a CLI command.
"""

from __future__ import annotations

import ctypes
import json
import logging
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import click

from unshackle.core.api.job_channel import JobProgress, apply_progress, write_json
from unshackle.core.config import config
from unshackle.core.constants import DOWNLOAD_CANCELLED, RunCancel, context_settings

log = logging.getLogger("mcp_worker")

WORKER_START_GRACE_S = 60.0
"""How long a created job may stay ``running`` with no worker pid before reconcile calls it dead.

The worker records its own pid as its first act, so a job older than this with no pid means the
spawn failed or the worker died before it could report in.
"""


def job_store_dir() -> Path:
    """The durable job store: one JSON file per MCP job under the cache directory."""
    return Path(config.directories.cache) / "mcp-jobs"


def worker_log_path(record_path: Path) -> Path:
    """The per-job log file a spawned worker's stdout/stderr are redirected to."""
    return record_path.with_name(f"{record_path.stem}.worker.log")


def process_alive(pid: int | None) -> bool:
    """Whether the process with this pid still exists (any owner), without killing it.

    ``os.kill(pid, 0)`` is not portable here: on Windows it terminates the process with that code
    instead of probing it. So Windows goes through kernel32 (``OpenProcess`` + ``GetExitCodeProcess``
    with ``STILL_ACTIVE``), POSIX through ``os.kill(pid, 0)``.
    """
    if not pid or pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        kernel32 = ctypes.windll.kernel32
        process_query_limited_information = 0x1000
        still_active = 259
        handle = kernel32.OpenProcess(process_query_limited_information, False, int(pid))
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == still_active
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # it exists, just owned by someone else
    except OSError:
        return False
    return True


@dataclass
class JobRecord:
    """One MCP job as the durable store holds it: the request, the live progress and the final result.

    The on-disk shape keeps the MCP tool contract's keys (``job_id``, ``kind``, ``service``,
    ``title_id``, ``status``, ``phase``, ``progress``, ``completed_tracks``, ``total_tracks``,
    ``speed``, ``output_files``, ``started_at``, ``finished_at``, ``cancel_requested``, and
    ``params``/``result`` in the full view) and adds the worker bookkeeping (``updated_at``,
    ``worker_pid``, ``job_file``). The server writes a record to create a job; the worker rewrites
    the same file with its progress and final result, so both sides talk through the file alone.
    """

    job_id: str
    service: str
    title_id: str
    params: dict[str, Any]
    kind: str = "download"
    status: str = "running"
    progress: JobProgress = field(default_factory=JobProgress)
    started_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    result: dict[str, Any] | None = None
    cancel_requested: bool = False
    worker_pid: int | None = None
    job_file: Path = Path("")

    def to_dict(self, full: bool = False) -> dict[str, Any]:
        """The job as JSON for the MCP tools; ``full`` adds the request ``params`` and the final ``result``."""
        entry: dict[str, Any] = {
            "job_id": self.job_id,
            "kind": self.kind,
            "service": self.service,
            "title_id": self.title_id,
            "status": self.status,
            "phase": self.progress.phase,
            "progress": self.progress.progress,
            "completed_tracks": self.progress.completed_tracks,
            "total_tracks": self.progress.total_tracks,
            "speed": self.progress.speed,
            "output_files": self.progress.output_files,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "cancel_requested": self.cancel_requested,
            "worker_pid": self.worker_pid,
            "worker_log": str(worker_log_path(self.job_file)) if self.job_file else None,
        }
        if full:
            entry["params"] = self.params
            entry["result"] = self.result
        return entry

    @classmethod
    def from_dict(cls, data: dict[str, Any], job_file: Path) -> JobRecord:
        """A record from its JSON object; the flattened progress keys land back on the embedded ``JobProgress``.

        ``to_dict`` flattens the progress fields (``phase``, ``progress``, ``completed_tracks``, …) onto the
        top level, so the reader rebuilds them into a ``JobProgress`` and hands it back as the record's
        ``progress`` field — otherwise a read-back job would lose the progress its worker wrote.
        """
        data = dict(data)
        progress_fields = {f.name: f for f in JobProgress.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        progress = JobProgress(**{name: data.pop(name) for name in progress_fields if name in data})
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        fields = {key: value for key, value in data.items() if key in known}
        fields["progress"] = progress
        if "job_file" in data:
            fields["job_file"] = Path(data["job_file"])
        else:
            fields["job_file"] = job_file
        if isinstance(fields.get("params"), dict):
            fields["params"] = dict(fields["params"])
        return cls(**fields)

    def write(self) -> None:
        """Persist the record atomically (``write_json`` replaces the file, so a reader never sees a partial write)."""
        payload = self.to_dict(full=True)
        payload["job_file"] = str(self.job_file)
        write_json(self.job_file, payload)

    def write_merged(self) -> None:
        """Persist the record, preserving the server-owned ``cancel_requested`` flag from the on-disk copy.

        The worker and the server both write this file: the worker writes progress, the server sets
        ``cancel_requested`` when a cancel is requested. A plain ``write()`` from the worker would
        clobber a cancel the server just set (the worker's in-memory copy is stale), so the worker
        merges: it keeps ``cancel_requested`` if the copy on disk has it. Once seen, the flag sticks
        in the worker's record too, so later writes keep it.
        """
        disk = JobRecord.read(self.job_file)
        if disk is not None and disk.cancel_requested:
            self.cancel_requested = True
        self.write()

    @classmethod
    def read(cls, path: Path) -> JobRecord | None:
        """The record stored at ``path``; None when the file is missing or unreadable."""
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            log.warning(f"Could not read job file {path}")
            return None
        if not isinstance(data, dict) or not data.get("job_id"):
            return None
        return cls.from_dict(data, Path(path))


class JobStore:
    """The durable MCP job registry: per-job JSON files under one directory.

    Every read goes to disk, so a restarted MCP server lists the same jobs the previous one
    registered, with the progress its (detached) workers kept writing. ``reconcile`` keeps the
    store honest across restarts: a ``running`` job whose worker process is gone — killed with the
    server, or dead by a crash — is marked ``error`` with a resume hint instead of spinning forever.
    """

    def __init__(self, directory: Path | None = None) -> None:
        self.directory = Path(directory) if directory else job_store_dir()

    def path(self, job_id: str) -> Path:
        return self.directory / f"{job_id}.json"

    def create(self, service: str, title_id: str, params: dict[str, Any], kind: str = "download") -> JobRecord:
        """Register a new ``running`` job on disk and return it; the caller spawns its worker next."""
        import uuid

        job_id = uuid.uuid4().hex[:12]
        record = JobRecord(job_id=job_id, kind=kind, service=service, title_id=title_id, params=params)
        record.job_file = self.path(job_id)
        record.write()
        return record

    def read(self, job_id: str) -> JobRecord | None:
        return JobRecord.read(self.path(job_id))

    def list(self) -> list[JobRecord]:
        """Every job in the store, newest first; unreadable files are skipped, not fatal."""
        records: list[JobRecord] = []
        try:
            candidates = sorted(self.directory.glob("*.json"))
        except OSError:
            return records
        for path in candidates:
            record = JobRecord.read(path)
            if record is not None:
                records.append(record)
        records.sort(key=lambda record: record.started_at, reverse=True)
        return records

    def reconcile(self) -> None:
        """Mark ``running`` jobs whose worker process is gone as ``error``, so the store never lies about them.

        A job with no worker pid yet gets a start grace (the worker records its pid as its first
        act); past it, the spawn failed or the worker died before reporting. A job with a pid whose
        process no longer exists ended without writing a result. Both get a resume hint, because
        ``retry_job`` re-runs the job with ``skip_existing`` and keeps what the dead run downloaded.
        """
        now = time.time()
        for record in self.list():
            if record.status != "running":
                continue
            if record.worker_pid is None:
                if now - record.started_at < WORKER_START_GRACE_S:
                    continue  # the worker has not reported in yet
                error = "The worker process never reported in (spawn failed or it died at startup)."
            elif not process_alive(record.worker_pid):
                error = (
                    f"Worker process {record.worker_pid} ended without reporting a result "
                    "(it may have been killed with an earlier MCP server or by a crash)."
                )
            else:
                continue
            record.status = "error"
            record.finished_at = now
            record.updated_at = now
            record.result = {
                "job_id": record.job_id,
                "service": record.service,
                "title_id": record.title_id,
                "files": [],
                "file_details": [],
                "skipped_subtitles": [],
                "error": f"{error} Re-run it with retry_job to resume with skip_existing.",
            }
            record.write()
            log.warning(f"Reconciled job {record.job_id}: {error}")

    def request_cancel(self, job_id: str) -> bool:
        """Set the durable cancel flag on a running job; True when the request landed."""
        record = self.read(job_id)
        if record is None or record.status != "running":
            return False
        record.cancel_requested = True
        record.updated_at = time.time()
        record.write()
        return True


def allow_job_breakaway() -> bool:
    """Let worker processes break away from the server's Windows job object (idempotent).

    The MCP SDK spawns ``unshackle mcp`` inside a Windows Job Object with
    ``JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE``, and every child the server spawns inherits that job
    membership — so workers would die with the server when the client closes the session, even
    though they are spawned detached. Adding ``JOB_OBJECT_LIMIT_BREAKAWAY_OK`` to the server's own
    job lets workers started with ``CREATE_BREAKAWAY_FROM_JOB`` leave the job and survive an MCP
    restart. No-op on POSIX (``start_new_session`` already gives workers their own process group,
    which ``killpg`` on shutdown does not reach) and best-effort everywhere: when it cannot run,
    workers still spawn and the durable store + reconcile keep the contract intact.
    """
    if os.name != "nt":
        return True
    try:
        import win32job
    except ImportError:
        log.debug("pywin32 not available; skipping job breakaway hardening")
        return False
    try:
        kernel32 = ctypes.windll.kernel32
        # IsProcessInJob with a NULL JobHandle reports (via Result) the process's current job
        # handle, which is the only way to reach the SDK's unnamed job object.
        job = ctypes.c_int(0)
        if not kernel32.IsProcessInJob(kernel32.GetCurrentProcess(), None, ctypes.byref(job)) or not job.value:
            return False
        extended = win32job.QueryInformationJobObject(job.value, win32job.JobObjectExtendedLimitInformation)
        limits = extended["BasicLimitInformation"]["LimitFlags"]
        if limits & win32job.JOB_OBJECT_LIMIT_BREAKAWAY_OK:
            return True
        extended["BasicLimitInformation"]["LimitFlags"] = limits | win32job.JOB_OBJECT_LIMIT_BREAKAWAY_OK
        win32job.SetInformationJobObject(job.value, win32job.JobObjectExtendedLimitInformation, extended)
        return True
    except Exception:  # noqa: BLE001 - best-effort hardening; never block a spawn on it
        log.debug("Could not enable job breakaway", exc_info=True)
        return False


def windows_creation_flags() -> int:
    """Detached-spawn flags for workers on Windows.

    ``DETACHED_PROCESS`` (no console) + ``CREATE_NEW_PROCESS_GROUP`` (its own group, so
    CTRL_BREAK_EVENT reaches it for cancels) + ``CREATE_BREAKAWAY_FROM_JOB`` (leaves the server's
    job object when :func:`allow_job_breakaway` has allowed it, so workers outlive the server).
    """
    return (
        subprocess.CREATE_NEW_PROCESS_GROUP
        | subprocess.DETACHED_PROCESS
        | subprocess.CREATE_BREAKAWAY_FROM_JOB
    )


def spawn_worker(record: JobRecord) -> subprocess.Popen:
    """Launch one detached worker process for ``record`` and return its handle.

    The worker is independent of the server: on Windows it gets its own process group and no
    console (``DETACHED_PROCESS``) and breaks away from the server's job object, on POSIX a new
    session (``start_new_session``), so an MCP restart does not take the download down with it.
    Its stdout/stderr go to the job's log file; everything it reports to the server goes through
    the job file.
    """
    record.job_file.parent.mkdir(parents=True, exist_ok=True)
    log_path = worker_log_path(record.job_file)
    allow_job_breakaway()
    kwargs: dict[str, Any] = {}
    if os.name == "nt":
        kwargs["creationflags"] = windows_creation_flags()
    else:
        kwargs["start_new_session"] = True
    with open(log_path, "ab", buffering=0) as worker_log:
        process = subprocess.Popen(
            [sys.executable, "-m", "unshackle.commands.mcp_worker", str(record.job_file)],
            stdout=worker_log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            **kwargs,
        )
    # Record the pid the OS gave us now, so the launching tool's immediate response is informative
    # (the worker also records os.getpid() as its first act — the same value — so this is belt-and-braces).
    record.worker_pid = process.pid
    record.write()
    log.info(f"Spawned worker pid {process.pid} for job {record.job_id} ({record.service}:{record.title_id})")
    return process


def signal_worker(record: JobRecord) -> bool:
    """Best-effort nudge to a running worker so it notices the cancel flag at its next checkpoint.

    The durable cancel is the flag in the job file (it survives an MCP restart); this only speeds
    the checkpoint up. Windows workers live in their own process group, so ``CTRL_BREAK_EVENT``
    reaches them; POSIX workers get ``SIGINT``. False when the worker is already gone.
    """
    if not record.worker_pid or not process_alive(record.worker_pid):
        return False
    try:
        if os.name == "nt":
            os.kill(record.worker_pid, signal.CTRL_BREAK_EVENT)
        else:
            os.kill(record.worker_pid, signal.SIGINT)
    except (OSError, ValueError) as e:
        log.debug(f"Could not signal worker {record.worker_pid} for job {record.job_id}: {e}")
        return False
    return True


class FileProgressSink:
    """The worker's progress sink: merges each update into one ``JobProgress`` and rewrites the job file.

    The same merge rules and fields as the REST API's worker sink (``apply_progress`` over
    ``JobProgress``), so both report progress identically. On every update it also checks the
    durable cancel flag: once ``cancel_requested`` is set, it flips the process-global cancel the
    CLI's Ctrl+C sets, and the download stops at its next checkpoint with status ``stopped``.
    """

    def __init__(self, record: JobRecord) -> None:
        self.record = record
        self.state = JobProgress()
        self._cancel_signalled = False

    def __call__(self, update: dict[str, Any]) -> None:
        """Write the record with ``update`` applied; a bad update is logged and dropped, never fatal."""
        try:
            state = replace(self.state)
            if apply_progress(state, update):
                self.state = state
                self.record.progress = state
                self.record.updated_at = time.time()
                self.record.write_merged()
        except ValueError as e:
            log.warning(f"Ignoring a download progress update: {e}")
        self._check_cancel()

    def _check_cancel(self) -> None:
        """Re-read the job file; when the server set ``cancel_requested``, stop the download at this checkpoint."""
        if self._cancel_signalled:
            return
        fresh = JobRecord.read(self.record.job_file)
        if fresh is None or not fresh.cancel_requested:
            return
        self._cancel_signalled = True
        self.record.cancel_requested = True  # keep the in-memory copy consistent for the next write_merged
        RunCancel.pressed = True
        DOWNLOAD_CANCELLED.set()
        log.info(f"Cancel requested for job {self.record.job_id}; stopping at the next checkpoint")


def run_download(
    service: str, title_id: str, params: dict[str, Any], progress_sink: Any = None
) -> tuple[str, dict[str, Any]]:
    """One download run, mirroring the dl command's own path; returns ``(status, result)``.

    ``params`` holds the dl options by their API name (the MCP tool's contract). ``status`` is
    ``completed``, ``error`` or ``stopped``; ``result`` carries the files written (each with its
    media metadata), the subtitles skipped and the download error, so the MCP client gets
    structured feedback instead of an exception.
    """
    from unshackle.commands.dl import dl
    from unshackle.core.api.handlers import DL_TRANSPORT_KEYS, instantiate_service
    from unshackle.core.dl_options import DL_OPTION_ALIASES, DL_OPTIONS
    from unshackle.core.launch import launch
    from unshackle.core.run_plan import PlanError, RunStopped, api_plan
    from unshackle.core.services import Services
    from unshackle.core.utils.service_params import cast_service_options

    def _result(status: str, error: str | None = None, **extra: Any) -> tuple[str, dict[str, Any]]:
        result: dict[str, Any] = {
            "job_id": None,  # the worker fills it from the record before writing
            "service": service,
            "title_id": title_id,
            "files": [],
            "file_details": [],
            "skipped_subtitles": [],
            "error": error,
        }
        result.update(extra)
        return status, result

    try:
        ctx = api_plan(params).context(dl.cli, service)
        # cast_plan casts only the API options; merge the CLI-only dl options the client sent, cast by their
        # dl click types, so an MCP client reaches every dl option the command line does.
        cli_only = {name for name, option in DL_OPTIONS.items() if option is None}
        extra = {
            DL_OPTION_ALIASES.get(name, name): value
            for name, value in params.items()
            if name in cli_only and name not in ("remote", "server")
        }
        if extra:
            try:
                ctx.params.update(cast_service_options(dl.cli.params, None, extra))
            except click.BadParameter as e:
                raise PlanError(str(e)) from None
        # remote/server follow the REST convention: `remote` is the server name, which sets the remote flag.
        if "remote" in params or "server" in params:
            ctx.params["remote"] = True
            ctx.params["server"] = params.get("server") or params.get("remote")
        launch(ctx, {"client_argv": f"unshackle mcp worker: download {service} {title_id}"})
        dl_instance = dl(ctx=ctx, **ctx.params)
        if params.get("import_file"):
            from unshackle.core.import_service import ImportService

            service_instance = ImportService(ctx, service, title_id, params["import_file"])
        else:
            service_instance = instantiate_service(ctx, Services.load(service), title_id, params, DL_TRANSPORT_KEYS)
    except PlanError as exc:
        return _result("error", str(exc))
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - report setup failures to the client
        log.exception("Download setup failed")
        return _result("error", f"{type(exc).__name__}: {exc}")

    outcome = None
    try:
        outcome = dl_instance.result(
            service=service_instance,
            progress_sink=progress_sink,
            **{
                **ctx.params,
                "select_titles": ctx.params.get("select_titles", False),
                "list_": ctx.params.get("list_", False),
                "list_titles": ctx.params.get("list_titles", False),
            },
        )
    except RunStopped as exc:
        return _result("stopped", exc.reason)
    except SystemExit as exc:
        if exc.code not in (0, None):
            return _result("error", f"Download exited with code {exc.code}.")
        outcome = dl_instance.outcome()
    except Exception as exc:  # noqa: BLE001 - report any download failure to the client
        log.exception("Download failed")
        return _result("error", f"{type(exc).__name__}: {exc}")

    error = str(outcome.error) if outcome.error is not None else None
    # dl.result() reports a download-worker failure in the outcome rather than raising it.
    result = _result(
        "error" if error else "completed",
        error,
        files=[str(p) for p in outcome.files],
        file_details=[file_details(Path(p)) for p in outcome.files],
        skipped_subtitles=outcome.skipped_subtitles,
    )
    return result


def _number(value: Any) -> int | float | None:
    """An ffprobe/MediaInfo number (often a string) as int/float, or None when it is not numeric."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() else number


def file_details(path: Path) -> dict[str, Any]:
    """The media metadata of one downloaded file: path, size, container format, duration, resolution, codecs.

    ffprobe (``-show_format -show_streams``) gives the container, duration and every stream (video/audio/subtitle
    codecs, resolution, channels); MediaInfo confirms the container format. Both are best-effort: a file that
    cannot be probed still reports its path and size.
    """
    import subprocess as _subprocess

    from unshackle.core import binaries

    details: dict[str, Any] = {"path": str(path)}
    try:
        details["size_bytes"] = path.stat().st_size
    except OSError:
        details["size_bytes"] = None

    probe: dict[str, Any] = {}
    if path.is_file() and binaries.FFProbe:
        try:
            run = _subprocess.run(
                [
                    str(binaries.FFProbe),
                    "-v",
                    "quiet",
                    "-print_format",
                    "json",
                    "-show_format",
                    "-show_streams",
                    str(path),
                ],
                capture_output=True,
                check=True,
            )
            probe = json.loads(run.stdout.decode("utf-8", errors="replace"))
        except Exception:  # noqa: BLE001 - metadata is best-effort
            probe = {}

    fmt = probe.get("format") or {}
    if fmt.get("format_name"):
        details["format"] = str(fmt["format_name"]).split(",")[0]
    if fmt.get("duration") is not None:
        details["duration_seconds"] = _number(fmt["duration"])

    video: dict[str, Any] | None = None
    audio: list[dict[str, Any]] = []
    subtitles: list[dict[str, Any]] = []
    for stream in probe.get("streams") or []:
        kind = stream.get("codec_type")
        language = (stream.get("tags") or {}).get("language")
        if kind == "video" and video is None:
            video = {
                "codec": stream.get("codec_name"),
                "width": stream.get("width"),
                "height": stream.get("height"),
                "duration_seconds": _number(stream.get("duration")),
                "frame_rate": stream.get("r_frame_rate") or stream.get("avg_frame_rate"),
                "bit_rate": _number(stream.get("bit_rate")),
            }
        elif kind == "audio":
            audio.append(
                {
                    "codec": stream.get("codec_name"),
                    "language": language,
                    "channels": stream.get("channels"),
                    "sample_rate": _number(stream.get("sample_rate")),
                    "bit_rate": _number(stream.get("bit_rate")),
                    "duration_seconds": _number(stream.get("duration")),
                }
            )
        elif kind == "subtitle":
            subtitles.append({"codec": stream.get("codec_name"), "language": language})

    if video is not None:
        details["resolution"] = {"width": video["width"], "height": video["height"]}
        details["video_codec"] = video["codec"]
        if details.get("duration_seconds") is None:
            details["duration_seconds"] = video["duration_seconds"]
    details["audio_tracks"] = audio
    details["subtitle_tracks"] = subtitles

    # MediaInfo's container name is cleaner than ffprobe's (e.g. "Matroska" vs "matroska,webm").
    try:
        from pymediainfo import MediaInfo

        for track in MediaInfo.parse(str(path)).tracks:
            if getattr(track, "track_type", None) == "General" and track.format:
                details["format"] = track.format
                break
    except Exception:  # noqa: BLE001 - format is best-effort
        pass
    details.setdefault("format", path.suffix.lstrip(".") or None)
    return details


def worker_main(job_file: Path) -> int:
    """Run one job end to end in this process and report it back into the job file.

    Returns the process exit code: 0 when the download completed, 1 when it errored or stopped.
    The worker is headless like the MCP server: a login prompt it cannot answer ends the run with
    a clear error, and a show_notice() message goes into the job's progress instead of a terminal.
    """
    record = JobRecord.read(job_file)
    if record is None:
        print(f"unshackle mcp-worker: no readable job at {job_file}", file=sys.stderr)
        return 2

    # Headless: logs to stderr (the spawn redirects it to the job's log file), Rich console silenced.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    from unshackle.core.console import console, set_notice_handler, set_prompt_handler

    console.quiet = True

    sink: FileProgressSink | None = None

    def _prompt(prompt: str, qr: str | None) -> str:
        raise RuntimeError(f"unshackle mcp worker is headless and cannot answer the prompt: {(prompt or '').strip()}")

    def _notice(message: str | None, qr: str | None) -> None:
        if message and sink is not None:
            sink({"notice": message, "qr": qr})

    set_prompt_handler(_prompt)
    set_notice_handler(_notice)

    # Record this worker's pid as its first act, so the server can tell a live worker from a dead one.
    record.worker_pid = os.getpid()
    record.updated_at = time.time()
    record.write_merged()

    sink = FileProgressSink(record)

    def _outcome_result(error: str | None) -> dict[str, Any]:
        return {
            "job_id": record.job_id,
            "service": record.service,
            "title_id": record.title_id,
            "files": [],
            "file_details": [],
            "skipped_subtitles": [],
            "error": error,
        }

    try:
        status, result = run_download(record.service, record.title_id, record.params, progress_sink=sink)
    except KeyboardInterrupt:
        # The server nudged this worker (CTRL_BREAK/SIGINT) to cancel; report a clean stop.
        status, result = "stopped", _outcome_result("Stopped by the cancel signal.")
    except Exception as exc:  # noqa: BLE001 - last resort: a crashed worker must still report
        log.exception("Download worker crashed")
        status, result = "error", _outcome_result(f"{type(exc).__name__}: {exc}")

    # A cancelled run reports as "stopped" (the cancel contract), even if the download itself would
    # have returned completed/error: the user asked for it to stop. Read the freshest cancel state
    # from disk, since the server may have set the flag after this worker's last progress write.
    disk = JobRecord.read(record.job_file)
    if (disk is not None and disk.cancel_requested) or record.cancel_requested:
        if status != "stopped":
            result["cancelled"] = True
            status = "stopped"

    result["job_id"] = record.job_id
    record.status = status
    record.finished_at = time.time()
    record.updated_at = record.finished_at
    record.result = result
    record.write_merged()
    log.info(f"Job {record.job_id} finished with status {status}")
    return 0 if status == "completed" else 1


@click.command(
    name="mcp-worker",
    short_help="Run one MCP download job in a separate process (the `unshackle mcp` server spawns these).",
    context_settings=context_settings,
)
@click.argument(
    "job_file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
)
def mcp_worker(job_file: Path) -> None:
    """
    Run one MCP download job in a separate process.

    \b
    JOB_FILE is the durable job JSON the `unshackle mcp` server registered (one per job under
    <cache>/mcp-jobs/). The worker performs the single download described by that job and reports
    its progress and final result back into the same file; it never talks to the server directly.

    \b
    This is the worker entry point the MCP server spawns per download (`python -m
    unshackle.commands.mcp_worker <job_file>`); this command runs the same worker for manual use.
    """
    raise SystemExit(worker_main(job_file))


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python -m unshackle.commands.mcp_worker <job_file.json>", file=sys.stderr)
        sys.exit(2)
    sys.exit(worker_main(Path(sys.argv[1])))

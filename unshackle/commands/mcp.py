"""The `unshackle mcp` command: an MCP (Model Context Protocol) STDIO server that exposes Unshackle's
functions as tools for LLMs and AI harnesses.

Everything the CLI can do is reachable here: listing services, searching and listing titles, downloading
titles (with every `dl` option), importing an export, managing CDM devices, the completion archive, the
configuration and the environment. On top of the CLI surface the server adds what an LLM needs: a job
registry with progress and cancellation, and media-file metadata (duration, resolution, codecs, tracks).

Time-consuming commands are async and job-based in BOTH modes: ``download_title`` and ``import_export``
register a job and return immediately with its job id (status ``running``); the agent monitors with
``get_download_job`` / ``list_download_jobs``, stops a run with ``cancel_download`` and resumes a finished
job with ``retry_job`` (re-runs with ``skip_existing``). What differs between the modes is WHERE the work
runs:

- **In-process (default, `unshackle mcp`):** the long-running work runs INSIDE the MCP process — the tool
  registers a job in an in-memory registry (``LocalJobRegistry``) and the download runs in a worker thread
  of the server itself via ``asyncio.to_thread`` (``run_download`` from ``unshackle.commands.mcp_worker``).
  Concurrent downloads are concurrent threads of this process.
- **Daemon-delegated (`unshackle --daemon <addr> mcp` or `unshackle mcp --daemon <addr>`):** the server
  still runs locally and speaks STDIO, but its long-running tools delegate execution to the daemon:
  ``download_title`` / ``import_export`` build a CLI argv (e.g. ``["dl", service, title_id, ...options]``)
  and hand it to ``DaemonClient.submit``; ``get_download_job`` / ``list_download_jobs`` / ``cancel_download``
  / ``retry_job`` query and act on the daemon (``get_job`` / ``list_jobs`` / ``cancel``). The heavy work then
  runs in isolated daemon-managed jobs, not inside the MCP process.

The daemon address comes from the command's own ``--daemon`` option or — when the option is not given —
from ``ctx.obj["daemon"]`` the base CLI set; a present address means daemon mode, an absent one means
in-process mode. The command carries ``daemon_local = True`` so the base's generic command forwarding does
not forward ``mcp`` wholesale: it runs locally and delegates internally.

The server speaks JSON-RPC 2.0 over STDIO, so stdout carries only the wire: logs and Rich output go to stderr
or are silenced, as `unshackle serve --quiet` does. `--config` swaps in another unshackle.yaml, and
`--cdm-file` registers a CDM device file that lives outside the standard wvds/prds folders.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from unshackle.commands.mcp_worker import file_details, run_download
from unshackle.core import config as config_module
from unshackle.core.api.job_channel import JobProgress, apply_progress
from unshackle.core.cdm.loader import register_device
from unshackle.core.config import Config, config
from unshackle.core.console import console, set_notice_handler, set_prompt_handler
from unshackle.core.constants import DOWNLOAD_CANCELLED, RunCancel, context_settings

if TYPE_CHECKING:
    from unshackle.core.daemon_protocol import DaemonClient

log = logging.getLogger("mcp")


@dataclass
class DownloadJob:
    """One job tracked by the in-process registry: the request, the live progress and the final result.

    The shape keeps the MCP tool contract's keys (``job_id``, ``kind``, ``service``, ``title_id``,
    ``status``, ``phase``, ``progress``, ``completed_tracks``, ``total_tracks``, ``speed``,
    ``output_files``, ``started_at``, ``updated_at``, ``finished_at``, ``cancel_requested``, and
    ``params``/``result`` in the full view). ``status`` is ``running`` while the work runs and becomes
    ``completed``, ``error`` or ``stopped`` when it ends. ``task`` is the asyncio task running the job,
    kept for reference only (never serialized).
    """

    job_id: str
    kind: str
    service: str
    title_id: str
    params: dict[str, Any]
    status: str = "running"
    progress: JobProgress = field(default_factory=JobProgress)
    started_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    result: dict[str, Any] | None = None
    cancel_requested: bool = False
    task: asyncio.Task | None = field(default=None, repr=False)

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
            "execution": "in-process",
        }
        if full:
            entry["params"] = self.params
            entry["result"] = self.result
        return entry


class LocalJobRegistry:
    """The in-process job registry: the jobs whose work runs inside this MCP server process.

    Unlike the daemon's job store, the registry lives in this process's memory: a restarted MCP server
    starts empty. The lock protects the state both threads touch — the worker thread (progress via
    :class:`LocalProgressSink`, the final status/result in :func:`_run_local_job`) and the event-loop
    thread (the job tools reading and cancelling).
    """

    def __init__(self) -> None:
        self.jobs: dict[str, DownloadJob] = {}
        self.lock = threading.Lock()

    def create(self, service: str, title_id: str, params: dict[str, Any], kind: str = "download") -> DownloadJob:
        """Register a new ``running`` job and return it; the caller starts its task next."""
        job = DownloadJob(job_id=uuid.uuid4().hex[:12], kind=kind, service=service, title_id=title_id, params=params)
        with self.lock:
            self.jobs[job.job_id] = job
        return job

    def get(self, job_id: str) -> DownloadJob | None:
        with self.lock:
            return self.jobs.get(job_id)

    def list(self) -> list[DownloadJob]:
        """Every registered job, newest first."""
        with self.lock:
            jobs = list(self.jobs.values())
        jobs.sort(key=lambda job: job.started_at, reverse=True)
        return jobs

    def request_cancel(self, job_id: str) -> bool:
        """Set the job's cancel flag; True when the request landed on a running job."""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None or job.status != "running":
                return False
            job.cancel_requested = True
            job.updated_at = time.time()
            return True


class LocalProgressSink:
    """The in-process job's progress sink: merges each update into the job's progress under the lock.

    The same merge rules and fields as the REST API's worker sink (``apply_progress`` over
    ``JobProgress``), so in-process jobs report progress identically to daemon/worker jobs. On every
    update it also checks the job's cancel flag: once ``cancel_requested`` is set, it flips the
    process-global cancel the CLI's Ctrl+C sets (:data:`DOWNLOAD_CANCELLED` / :data:`RunCancel`), and
    the download stops at its next checkpoint with status ``stopped``.
    """

    def __init__(self, job: DownloadJob, lock: threading.Lock) -> None:
        self.job = job
        self.lock = lock
        self._cancel_signalled = False

    def __call__(self, update: dict[str, Any]) -> None:
        """Record the update on the job; a bad update is logged and dropped, never fatal."""
        try:
            with self.lock:
                state = replace(self.job.progress)
                if apply_progress(state, update):
                    self.job.progress = state
                    self.job.updated_at = time.time()
        except ValueError as e:
            log.warning(f"Ignoring a download progress update: {e}")
        self._check_cancel()

    def _check_cancel(self) -> None:
        """When the job's cancel flag is set, stop the download at this checkpoint."""
        if self._cancel_signalled:
            return
        with self.lock:
            if not self.job.cancel_requested:
                return
            self._cancel_signalled = True
        RunCancel.pressed = True
        DOWNLOAD_CANCELLED.set()
        log.info(f"Cancel requested for job {self.job.job_id}; stopping at the next checkpoint")


def _job_error_result(job: DownloadJob, error: str) -> dict[str, Any]:
    """The error result shape every failed in-process job reports."""
    return {
        "job_id": job.job_id,
        "service": job.service,
        "title_id": job.title_id,
        "files": [],
        "file_details": [],
        "skipped_subtitles": [],
        "error": error,
    }


async def _run_local_job(job: DownloadJob, registry: LocalJobRegistry) -> None:
    """Run one job inside this process and record its outcome on the job.

    The work is ``run_download`` (the same runner the detached workers use) on a worker thread via
    ``asyncio.to_thread``: the download never blocks the event loop, so the server keeps serving tools
    while it runs. A leaked exception or a cancelled task still lands a status on the job.
    """
    sink = LocalProgressSink(job, registry.lock)
    try:
        status, result = await asyncio.to_thread(
            run_download, job.service, job.title_id, job.params, progress_sink=sink
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - a crashed run must still report through the job
        log.exception(f"Job {job.job_id} crashed")
        status, result = "error", _job_error_result(job, f"{type(exc).__name__}: {exc}")

    with registry.lock:
        if job.cancel_requested and status != "stopped":
            result["cancelled"] = True
            status = "stopped"
        result["job_id"] = job.job_id
        job.status = status
        job.finished_at = time.time()
        job.updated_at = job.finished_at
        job.result = result
    log.info(f"Job {job.job_id} finished with status {status}")


def _job_task_done(task: asyncio.Task, job: DownloadJob, lock: threading.Lock) -> None:
    """The lifecycle callback of a launched job: a leaked BaseException or a cancellation still lands a status.

    ``_run_local_job`` catches ordinary exceptions itself; this catches what escaped it and the
    cancellation case, so a job never ends without a status.
    """
    with lock:
        if task.cancelled():
            job.status = "stopped"
            job.finished_at = time.time()
            job.updated_at = job.finished_at
            job.result = _job_error_result(job, "The job was cancelled.")
            return
        exc = task.exception()
        if exc is not None:
            job.status = "error"
            job.finished_at = time.time()
            job.updated_at = job.finished_at
            job.result = _job_error_result(job, f"{type(exc).__name__}: {exc}")


# Strong references to the launched job tasks: asyncio only keeps weak references, so a task with no
# other reference can be garbage-collected mid-run. Entries leave through the tasks' own done-callbacks.
_BACKGROUND_TASKS: set[asyncio.Task] = set()


def _start_job(job: DownloadJob, registry: LocalJobRegistry) -> None:
    """Launch the job's work in a worker thread of this process and keep the task alive until it ends."""
    task = asyncio.create_task(_run_local_job(job, registry))
    job.task = task
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_TASKS.discard)
    task.add_done_callback(partial(_job_task_done, job=job, lock=registry.lock))


def _job_response(job: DownloadJob, message: str) -> dict[str, Any]:
    """The immediate response of a launching tool: the job's current state plus a monitoring hint."""
    entry = job.to_dict()
    entry["message"] = message
    return entry


def _headless_prompt(prompt: str, qr: str | None) -> str:
    """The prompt handler of the headless MCP server: there is no terminal to answer on, so a prompt ends the run.

    Without it a login prompt would read STDIN, which is the JSON-RPC wire, and corrupt the protocol.
    """
    raise RuntimeError(f"unshackle mcp is headless and cannot answer the prompt: {(prompt or '').strip()}")


def _headless_notice(message: str | None, qr: str | None) -> None:
    """The notice handler of the headless MCP server: a show_notice() message goes to the stderr log."""
    if message:
        log.info(message)


def _apply_config(config_path: Path) -> None:
    """Swap in the unshackle.yaml at ``config_path`` and re-discover the services it names.

    The swap replaces every Config section in place, as `serve`'s config reload does, so the singleton every
    module reads sees the new file. Services are discovered from the config at import, so a changed
    ``directories.services`` needs a fresh discovery; the service classes reload lazily on first use.
    """
    fresh = Config.from_yaml(config_path)
    vars(config).update(vars(fresh))
    config_module.config_path = config_path

    from unshackle.core import services as services_module

    paths, shadowed = services_module.discover_services()
    services_module.SERVICES[:] = paths
    services_module.SHADOWED[:] = shadowed
    services_module.MODULES.clear()
    services_module.ALIASES.clear()
    services_module.LOAD_ERRORS.clear()
    log.info(f"Config loaded from {config_path}; {len(paths)} service(s) discovered")


# The daemon-mode helpers below bridge the MCP job tools and unshackle.core.daemon_protocol: the launch
# tools build a CLI argv and submit it, the job tools read the daemon's JobInfo back into the same job
# shape the in-process registry reports.


_DAEMON_STATUS_MAP = {
    "queued": "running",
    "running": "running",
    "done": "completed",
    "failed": "error",
    "cancelled": "stopped",
}
"""Daemon job status → the MCP job vocabulary (running, completed, error, stopped) both modes share."""


def _map_daemon_status(status: Any) -> str:
    """One daemon status (``JobStatus`` enum or string) in the MCP job vocabulary; unknown values pass through."""
    value = getattr(status, "value", status)
    return _DAEMON_STATUS_MAP.get(str(value).lower(), str(value))


def _job_info_fields(info: Any) -> dict[str, Any]:
    """A daemon ``JobInfo`` as a plain dict: dataclass, mapping or attribute bag — defensively.

    The daemon protocol is owned by another module, so this reads whatever fields it carries without
    assuming its exact shape.
    """
    import dataclasses

    if dataclasses.is_dataclass(info) and not isinstance(info, type):
        return dataclasses.asdict(info)
    if isinstance(info, dict):
        return dict(info)
    if hasattr(info, "__dict__"):
        return {key: value for key, value in vars(info).items() if not key.startswith("_")}
    return {}


def _job_info_to_dict(info: Any) -> dict[str, Any]:
    """One daemon ``JobInfo`` as the MCP job shape, so both modes answer the job tools identically.

    ``status`` is mapped to the shared vocabulary (queued/running → running, done → completed, failed →
    error, cancelled → stopped) and the daemon's own value is kept in ``daemon_status``. The daemon's
    ``JobInfo`` carries no service/title/kind fields, so those come from the argv (``dl``/``import``)
    when the info does not carry them; a dict ``progress`` is flattened onto the job's progress keys
    (phase, progress, completed_tracks, …), the same shape the in-process jobs report.
    """
    data = _job_info_fields(info)
    raw_status = data.get("status")
    argv = data.get("argv")
    argv_tokens = [str(token) for token in argv] if isinstance(argv, (list, tuple)) else []
    kind = data.get("kind")
    if not kind:
        kind = "import" if argv_tokens and argv_tokens[0] == "import" else "download"
    entry: dict[str, Any] = {
        "job_id": data.get("job_id") or data.get("id"),
        "kind": kind,
        "service": data.get("service"),
        "title_id": data.get("title_id"),
        "status": _map_daemon_status(raw_status) if raw_status is not None else None,
        "daemon_status": str(getattr(raw_status, "value", raw_status)) if raw_status is not None else None,
        "execution": "daemon",
    }
    for key in ("started_at", "finished_at", "exit_code", "params", "result", "error", "message"):
        if key in data:
            entry[key] = data[key]
    progress = data.get("progress")
    if isinstance(progress, dict):
        for key in ("phase", "progress", "completed_tracks", "total_tracks", "speed", "output_files"):
            if key in progress:
                entry[key] = progress[key]
    elif progress is not None:
        entry["progress"] = progress
    if argv_tokens and argv_tokens[0] == "dl" and len(argv_tokens) >= 3:
        if not entry.get("service"):
            entry["service"] = argv_tokens[1]
        if not entry.get("title_id"):
            entry["title_id"] = argv_tokens[2]
    return entry


def _dl_flags(params: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    """MCP params (dl options by API name) as the dl command's own click flags, plus structured options.

    The flags are read from the dl command's own params (``--quality``, ``--cdm``, ``--output``, …), so
    the argv the daemon runs carries exactly the options the in-process mode would apply — not a guessed
    spelling. A bool lands as a bare flag (false skips it, the click default covers it), a list as its
    comma-separated form, any other value as ``str()``. ``service_params`` does not fit argv: it travels
    as a structured option.
    """
    from unshackle.commands.dl import dl as dl_command
    from unshackle.core.dl_options import DL_OPTION_ALIASES

    flags: dict[str, str] = {}
    for param in dl_command.cli.params:
        long_opts = [opt for opt in param.opts if opt.startswith("--")]
        if long_opts and param.name:
            flags[param.name] = max(long_opts, key=len)

    argv_args: list[str] = []
    options: dict[str, Any] = {}
    seen: set[str] = set()
    for name, value in params.items():
        if name in ("import_file", "service_params") or value is None:
            continue
        flag = flags.get(name) or flags.get(DL_OPTION_ALIASES.get(name, name)) or f"--{name.replace('_', '-')}"
        if flag in seen:
            continue  # cdm and cdm_name carry the same device: emit the flag once
        seen.add(flag)
        if isinstance(value, bool):
            if value:
                argv_args.append(flag)
        elif isinstance(value, (list, tuple)):
            joined = ",".join(str(item) for item in value)
            if joined:
                argv_args.extend([flag, joined])
        else:
            argv_args.extend([flag, str(value)])
    if params.get("service_params"):
        options["service_params"] = dict(params["service_params"])
    return argv_args, options


def _download_argv(service: str, title_id: str, params: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    """The daemon argv for one download: ``["dl", ...the dl flags, service, title_id]`` plus structured options.

    The dl flags are the ``dl`` group's own click options, and a Click group parses its options *before* the
    subcommand name, so the flags lead the argv and ``service``/``title_id`` close it as the subcommand and its
    argument. Putting the flags after the subcommand (``["dl", service, title_id, *flags]``) makes the service's
    own command parse them, and it does not declare options like ``--s-lang``/``--output`` — the download then
    dies with ``No such option``. The in-process worker (:func:`run_download`) builds its context from ``params``
    and is unaffected; this argv is what the daemon runs as ``python -m unshackle <argv>``.
    """
    flag_args, options = _dl_flags(params)
    return ["dl", *flag_args, service, title_id], options


def _import_argv(export_file: Path, title_id: str | None, params: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    """The daemon argv for one import: ``["import", export_file, ...the dl flags]`` plus structured options.

    ``unshackle import`` forwards any dl options after the export file verbatim, so the flags map exactly
    as they do for a download; ``title_id`` travels as a structured hint.
    """
    flag_args, options = _dl_flags(params)
    if title_id:
        options["title_id"] = title_id
    return ["import", str(export_file), *flag_args], options


def _daemon_submit_response(
    submitted: dict[str, Any], daemon: DaemonClient, kind: str, service: str, title_id: str, label: str
) -> dict[str, Any]:
    """The immediate response of a launching tool in daemon mode: the daemon's job plus a monitoring hint."""
    job_id = submitted.get("job_id")
    raw_status = submitted.get("status")
    entry: dict[str, Any] = {
        "job_id": job_id,
        "kind": kind,
        "service": service,
        "title_id": title_id,
        "status": _map_daemon_status(raw_status) if raw_status is not None else None,
        "execution": "daemon",
        "message": (
            f"{label} submitted to the unshackle daemon; the work runs in a daemon-managed job, not in "
            f"this MCP process. Monitor it with get_download_job(job_id='{job_id}') or list_download_jobs(); "
            f"stop it with cancel_download(job_id='{job_id}')."
        ),
    }
    if raw_status is not None:
        entry["daemon_status"] = str(getattr(raw_status, "value", raw_status))
    if submitted.get("ws_url"):
        entry["ws_url"] = submitted["ws_url"]
    base_url = getattr(daemon, "base_url", None)
    if base_url:
        entry["daemon"] = str(base_url)
    return entry


def _resolve_daemon_client(ctx: click.Context, option_value: str | None) -> DaemonClient | None:
    """The daemon this mcp run delegates to, or None for in-process mode.

    The address comes from the command's own ``--daemon`` option or — when the option is not given —
    from ``ctx.obj["daemon"]`` the base CLI set (the option defaults to it), falling back to the base
    group's parsed ``--daemon`` param. ``ctx.obj["daemon"]`` may be an address string (built into a
    :class:`DaemonClient` here) or an already-built client the base handed down.
    ``unshackle.core.daemon_protocol`` is imported lazily, so in-process mode works even where the
    daemon module is not installed.
    """
    candidate = option_value
    if not candidate:
        obj = getattr(ctx, "obj", None)
        if isinstance(obj, dict):
            candidate = obj.get("daemon")
    if not candidate and ctx.parent is not None:
        # The base CLI parsed its own --daemon: fall back to the parent's param when it did not put the
        # address in ctx.obj (the two channels carry the same URL).
        parent_daemon = ctx.parent.params.get("daemon")
        if parent_daemon:
            candidate = parent_daemon
    if not candidate:
        return None
    if isinstance(candidate, str):
        try:
            from unshackle.core.daemon_protocol import DaemonClient
        except ImportError as e:
            log.error(f"Daemon mode needs unshackle.core.daemon_protocol, which is not available: {e}")
            raise SystemExit(1) from e
        log.info(f"MCP delegating long-running work to the unshackle daemon at {candidate}")
        return DaemonClient(candidate)
    if hasattr(candidate, "submit") and hasattr(candidate, "get_job"):
        log.info("MCP delegating long-running work to the daemon client from ctx.obj")
        return candidate
    log.warning(f"Ignoring an unusable daemon value from the base CLI: {candidate!r}")
    return None


def _close_daemon(daemon: DaemonClient | None) -> None:
    """Best-effort close of the daemon client's HTTP session when the server exits.

    ``DaemonClient`` opens its aiohttp session lazily; closing it here keeps the shutdown free of
    'unclosed session' noise. A failure is logged and swallowed: cleanup must never mask the exit.
    """
    close = getattr(daemon, "close", None)
    if not callable(close):
        return
    try:
        result = close()
        if asyncio.iscoroutine(result):
            asyncio.run(result)
    except Exception as e:  # noqa: BLE001 - shutdown cleanup must not mask the server's exit
        log.debug(f"Could not close the daemon client cleanly: {e}")


# The media-metadata helper the job tools share with the download workers lives in
# unshackle.commands.mcp_worker (``file_details``), so the server and the workers report the
# same shape; it is imported at the top of this module.


def _parse_cdm_file(path: Path) -> dict[str, Any]:
    """The real capabilities of one CDM device file (.wvd or .prd), mirroring `unshackle wvd parse`.

    Loads the file with the parsers the CLI uses — pywidevine for a .wvd, pyplayready for a .prd — so every
    value is the device's own, not an assumption. Reports the DRM system, security level, HDCP level, system
    id and device model, plus the device flags, private key, client id and VMP the file carries.
    """
    system = "playready" if path.suffix.lower() == ".prd" else "widevine"
    result: dict[str, Any] = {"path": str(path), "system": system}
    try:
        if system == "playready":
            from pyplayready.device import Device as PlayReadyDevice

            device = PlayReadyDevice.load(path)
            result["security_level"] = f"SL{device.security_level}"
            result["device_model"] = device.group_certificate.get_name() or device.get_name()
            result["system_id"] = None  # a .prd carries no Widevine-style system id
            result["hdcp_level"] = None  # not carried in a .prd file
            result["device_type"] = None
            result["flags"] = None
            result["has_private_key"] = bool(device.encryption_key and device.signing_key)
            result["has_client_id"] = True
            result["has_vmp"] = False
        else:
            from pywidevine.device import Device as WidevineDevice
            from pywidevine.license_protocol_pb2 import ClientIdentification

            device = WidevineDevice.load(path)
            result["security_level"] = f"L{device.security_level}"
            result["system_id"] = str(device.system_id)
            result["device_model"] = next(
                (nv.value for nv in device.client_id.client_info if nv.name == "model_name"),
                device.type.name if device.type else None,
            )
            hdcp = device.client_id.client_capabilities.max_hdcp_version
            result["hdcp_level"] = ClientIdentification.ClientCapabilities.HdcpVersion.Name(hdcp)
            result["device_type"] = device.type.name if device.type else None
            result["flags"] = device.flags or None
            result["has_private_key"] = bool(device.private_key)
            result["has_client_id"] = bool(device.client_id)
            result["has_vmp"] = bool(device.client_id.vmp_data)
    except Exception as e:  # noqa: BLE001 - a malformed device file is reported, not raised
        result["error"] = f"{type(e).__name__}: {e}"
    return result


def _aggregate_tracks(lists: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """The resolution/language ladder of one title's serialized tracks, with the raw count behind each rung.

    A series can carry hundreds of tracks per title (ATVP lists every rendition), and the flat serialized list
    overflows the MCP message frame. The ladder keeps the distinct video (height, codec), audio (codec,
    language) and subtitle (codec, language) options, each rung with how many tracks share it, plus the raw
    per-kind totals under ``counts`` so nothing is silently dropped.
    """

    def ladder(kind: str, fields: tuple[str, ...]) -> list[dict[str, Any]]:
        rungs: dict[tuple, dict[str, Any]] = {}
        for track in lists[kind]:
            key = tuple(track.get(field) for field in fields)
            rungs.setdefault(key, {field: value for field, value in zip(fields, key, strict=True)} | {"count": 0})[
                "count"
            ] += 1
        return list(rungs.values())

    video = ladder("video", ("height", "codec"))
    video.sort(key=lambda rung: (-(rung["height"] or 0), str(rung["codec"] or "")))
    return {
        "video": video,
        "audio": ladder("audio", ("codec", "language")),
        "subtitles": ladder("subtitles", ("codec", "language")),
        "counts": {kind: len(lists[kind]) for kind in ("video", "audio", "subtitles")},
    }


# The download run itself lives in unshackle.commands.mcp_worker (``run_download``): the in-process mode
# runs it on a worker thread of this server (asyncio.to_thread, tracked by LocalJobRegistry), while the
# daemon mode delegates the same run to a daemon-managed job. Either way the work reports status, live
# progress and the final result through the job tools below. See mcp_worker for the run, the progress
# sink contract and the cancel protocol.


def _build_server(daemon: DaemonClient | None = None) -> MCPServer:
    """The Unshackle MCP server with its tools registered.

    ``daemon`` None (the default) builds the in-process server: long-running work runs in this process.
    A :class:`DaemonClient` builds the daemon-delegated server: the same tools, but the long-running
    ones submit their work to the daemon instead of running it here.
    """
    server = MCPServer(
        name="unshackle",
        instructions=(
            "Unshackle exposes streaming-service title search and download as tools. Use list_services to see the "
            "services, search_titles to find a title id, list_titles to see a title's episodes, list_tracks to see "
            "a title's media tracks (video/audio/subtitles), and download_title to download it. Downloads run as "
            "background jobs: download_title returns a job id immediately, and get_download_job / list_download_jobs "
            "report the job's status, live progress and final result; cancel_download stops a running job and "
            "retry_job re-runs a job with skip_existing. Concurrent downloads are supported. By default the work "
            "runs in the MCP server process; when a daemon address is configured (--daemon or the base CLI's "
            "--daemon), the long-running work is delegated to daemon-managed jobs instead — the job tools work the "
            "same either way. Pass cdm to download_title or list_tracks to pick a CDM device by name (list_cdms "
            "reports each device's capabilities; parse_cdm parses one device file), or cdm_file to register one on "
            "the fly. Other tools: import_export (also a background job), list_downloads, remove_download, "
            "get_file_info, get_config, set_config, reload_services, clear_cache, check_environment."
        ),
    )
    registry = LocalJobRegistry()

    @server.tool()
    def list_services() -> dict[str, Any]:
        """List the Unshackle services configured in this installation, with a description and aliases each."""
        from unshackle.core.services import Services

        services: list[dict[str, Any]] = []
        for tag in Services.get_tags():
            entry: dict[str, Any] = {"tag": tag}
            try:
                service_cls = Services.load(tag)
                doc = (service_cls.__doc__ or "").strip()
                if doc:
                    entry["description"] = doc.split("\n\n")[0].split("\n")[0].strip()
                aliases = getattr(service_cls, "ALIASES", ()) or ()
                if aliases:
                    entry["aliases"] = list(aliases)
                short_help = getattr(getattr(service_cls, "cli", None), "short_help", None)
                if isinstance(short_help, str) and short_help.lower().startswith("http"):
                    entry["url"] = short_help
            except Exception as e:  # noqa: BLE001 - one broken service must not break the list
                entry["error"] = str(e)
            services.append(entry)
        return {"services": services}

    @server.tool()
    async def search_titles(service: str, query: str, profile: str | None = None) -> dict[str, Any]:
        """Search a service's catalogue for titles matching a query.

        Returns the matching titles with their ids; pass an id to download_title to download it.
        """
        from unshackle.core.api.handlers import run_service_search, validate_service

        tag = validate_service(service)
        if not tag:
            raise ToolError(f"Unknown service '{service}'; call list_services to see the services.")
        data: dict[str, Any] = {"service": tag, "query": query}
        if profile:
            data["profile"] = profile
        try:
            results = await asyncio.to_thread(run_service_search, data, tag, query)
        except Exception as e:  # noqa: BLE001 - a search failure is reported, not raised
            raise ToolError(f"Could not search {tag} for '{query}': {e}") from e
        return {"service": tag, "query": query, "count": len(results), "results": results}

    @server.tool()
    async def list_titles(service: str, title_id: str, profile: str | None = None) -> dict[str, Any]:
        """List the titles of a service entry: the episodes of a series, the songs of an album, or one movie.

        ``service`` and ``title_id`` come from search_titles or list_services. Returns each title with its id,
        name, type, year, season/episode number and language; pass an id to download_title to download it.
        """
        from unshackle.core.api.handlers import (
            LIST_TITLES,
            RequestCache,
            launch_served,
            listed_titles,
            validate_service,
        )
        from unshackle.core.wire import serialize_title

        tag = validate_service(service)
        if not tag:
            raise ToolError(f"Unknown service '{service}'; call list_services to see the services.")
        data: dict[str, Any] = {"service": tag, "title_id": title_id}
        if profile:
            data["profile"] = profile
        request_cache = RequestCache()
        try:
            launched = await asyncio.to_thread(
                launch_served, LIST_TITLES, data, tag, title_id, profile, None, request_cache
            )
            service_instance = launched.service
            titles = await asyncio.to_thread(service_instance.get_titles)
        except Exception as e:  # noqa: BLE001 - a service listing failure is reported, not raised
            raise ToolError(f"Could not list titles of {title_id} on {tag}: {e}") from e
        title_list = [serialize_title(t, service_instance) for t in listed_titles(titles)]
        return {"service": tag, "title_id": title_id, "count": len(title_list), "titles": title_list}

    @server.tool()
    async def list_tracks(
        service: str, title_id: str, cdm: str | None = None, profile: str | None = None
    ) -> dict[str, Any]:
        """List the media tracks of a title — the video resolution ladder, the audio tracks and the subtitle
        tracks — mirroring the CLI `dl --list`, which lists every track of each title before track selection.

        ``service`` and ``title_id`` come from search_titles or list_services. ``cdm`` picks the CDM device by
        name (see list_cdms) the same way download_title does; without it the service's configured device is
        used. Returns each title with its video ladder (height, codec), audio ladder (codec, language) and
        subtitle ladder (codec, language) — every distinct option the title offers, each rung with the count of
        tracks behind it and the raw per-kind totals under ``counts``. Aggregated from the same serialization
        the server sends a remote client, so the output matches what `dl --list` renders without overflowing
        the MCP message frame on series with hundreds of tracks per title.
        """
        from unshackle.core.api.handlers import (
            LIST_TITLES,
            RequestCache,
            launch_served,
            listed_titles,
            validate_service,
        )
        from unshackle.core.cdm.loader import find_device, load_cdm
        from unshackle.core.wire import serialize_title, serialize_tracks

        tag = validate_service(service)
        if not tag:
            raise ToolError(f"Unknown service '{service}'; call list_services to see the services.")
        if cdm and find_device(cdm) is None:
            raise ToolError(f"Unknown CDM device '{cdm}'; call list_cdms to see the devices.")

        data: dict[str, Any] = {"service": tag, "title_id": title_id}
        if profile:
            data["profile"] = profile
        request_cache = RequestCache()
        try:
            launched = await asyncio.to_thread(
                launch_served, LIST_TITLES, data, tag, title_id, profile, None, request_cache
            )
            service_instance = launched.service
            if cdm:
                # dl --cdm semantics: the named device backs the run; give the launched service the device.
                device = await asyncio.to_thread(load_cdm, cdm, service_name=tag)
                ctx = getattr(service_instance, "ctx", None)
                if ctx is not None and getattr(ctx, "obj", None) is not None:
                    ctx.obj.cdm = device
                if hasattr(service_instance, "cdm"):
                    service_instance.cdm = device
            titles = await asyncio.to_thread(service_instance.get_titles)
        except Exception as e:  # noqa: BLE001 - a service listing failure is reported, not raised
            raise ToolError(f"Could not list tracks of {title_id} on {tag}: {e}") from e

        entries: list[dict[str, Any]] = []
        for title in listed_titles(titles):
            try:
                tracks = await asyncio.to_thread(service_instance.get_tracks, title)
            except Exception as e:  # noqa: BLE001 - a per-title track failure is reported, not raised
                raise ToolError(f"Could not list the tracks of {title} on {tag}: {e}") from e
            entries.append(
                {
                    "title": serialize_title(title, service_instance),
                    "tracks": _aggregate_tracks(serialize_tracks(tracks, title)),
                }
            )
        return {"service": tag, "title_id": title_id, "count": len(entries), "titles": entries}

    @server.tool()
    async def download_title(
        service: str,
        title_id: str,
        cdm: str | None = None,
        quality: int | str | list[int] | list[str] | None = None,
        lang: str | list[str] | None = None,
        output_dir: str | None = None,
        profile: str | None = None,
        service_params: dict[str, Any] | None = None,
        cdm_file: str | None = None,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Download a title from a service, decrypting and muxing it with the configured CDM.

        ``cdm`` picks the CDM device by name (see list_cdms); without it the service's configured device is used.
        ``cdm_file`` registers a CDM device file (.wvd/.prd) that lives outside the standard wvds/prds folders and
        uses it for this download. ``quality`` is a height or list of heights (``1080``, ``"1080p"``,
        ``[1080, 720]`` or ``"1080,720"`` — the same forms the CLI ``--quality`` accepts); ``lang`` a language
        tag or comma-separated tags (``"en"``, ``["orig", "en"]`` — the same forms the CLI ``--lang`` accepts).
        ``service_params`` carries the service's own click options (e.g. ITUNES ``{"region": "br"}``).

        ``options`` is a generic object covering any other dl option by its API name (e.g.
        ``{"vcodec": "HEVC", "workers": 4, "no_mux": true, "wanted": "S01-S03"}``). Named parameters take
        precedence over ``options`` for the same option.

        The download runs as a background job: this call returns immediately with the job id and status
        ``running``. In daemon mode the work runs as a daemon-managed job; by default it runs in this
        server process. Poll ``get_download_job(job_id)`` (or ``list_download_jobs()``) for live progress
        and the final result — the files written with their media metadata, the subtitles skipped, and a
        download error if one occurred — and stop the run with ``cancel_download(job_id)``.
        """
        from unshackle.core.api.handlers import validate_service
        from unshackle.core.utils.click_types import LANGUAGE_RANGE, QUALITY_LIST

        tag = validate_service(service)
        if not tag:
            raise ToolError(f"Unknown service '{service}'; call list_services to see the services.")

        params: dict[str, Any] = dict(options or {})
        # Named parameters take precedence over the generic options object for the same option.
        if cdm:
            params["cdm"] = cdm
            # "cdm_name" is the click param name of --cdm; the worker's run_download merges CLI-only options by it.
            params["cdm_name"] = cdm
        if quality is not None:
            params["quality"] = QUALITY_LIST.convert(quality)
        if lang:
            params["lang"] = LANGUAGE_RANGE.convert(lang)
        if output_dir:
            params["output_dir"] = output_dir
        if profile:
            params["profile"] = profile
        if service_params:
            params["service_params"] = service_params
        if cdm_file:
            name = Path(cdm_file).stem
            register_device(name, Path(cdm_file))
            params["cdm"] = name
            params["cdm_name"] = name

        if daemon is not None:
            argv, options = _download_argv(tag, title_id, params)
            submitted = await daemon.submit(argv, options=options or None)
            return _daemon_submit_response(
                submitted, daemon, "download", tag, title_id, f"Download of {title_id} on {tag}"
            )

        job = registry.create(tag, title_id, params, kind="download")
        _start_job(job, registry)
        return _job_response(
            job,
            f"Download of {title_id} on {tag} started as a background job in this server process. "
            f"Monitor it with get_download_job(job_id='{job.job_id}') or list_download_jobs(); "
            f"stop it with cancel_download(job_id='{job.job_id}').",
        )

    @server.tool()
    async def import_export(
        export_file: str,
        title_id: str | None = None,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Reconstruct a download (download, decrypt, mux) from an --export JSON file, without re-contacting the service.

        Mirrors `unshackle import`. ``export_file`` is the path to the export JSON. ``title_id`` optionally picks
        which title of the export to rebuild (the first by default). ``options`` carries any dl options by their
        API name.

        The import runs as a background job: this call returns immediately with the job id and status
        ``running``. In daemon mode the work runs as a daemon-managed job; by default it runs in this
        server process. Poll ``get_download_job(job_id)`` (or ``list_download_jobs()``) for live progress
        and the final result — the files written with their media metadata, and a download error if one
        occurred — and stop the run with ``cancel_download(job_id)``.
        """
        import mediaexport

        path = Path(export_file)
        if not path.is_file():
            raise ToolError(f"Export file not found: {export_file}")
        try:
            doc = mediaexport.read(path)
        except mediaexport.ExportError as e:
            raise ToolError(f"{export_file} is not a usable export file: {e}") from e
        service_tag = doc.service_tag
        if not service_tag:
            raise ToolError("Export file does not name the service it came from.")

        params: dict[str, Any] = dict(options or {})
        params["import_file"] = str(path)
        resolved_title = title_id or (doc.titles[0].id if doc.titles else "")

        if daemon is not None:
            argv, options = _import_argv(path, resolved_title, params)
            submitted = await daemon.submit(argv, options=options or None)
            return _daemon_submit_response(
                submitted, daemon, "import", service_tag, resolved_title, f"Import of {export_file}"
            )

        job = registry.create(service_tag, resolved_title, params, kind="import")
        _start_job(job, registry)
        return _job_response(
            job,
            f"Import of {export_file} started as a background job in this server process. "
            f"Monitor it with get_download_job(job_id='{job.job_id}') or list_download_jobs(); "
            f"stop it with cancel_download(job_id='{job.job_id}').",
        )

    @server.tool()
    def list_cdms() -> dict[str, Any]:
        """List the CDM devices download_title can use, from the config, --cdm-file registrations and the
        wvds/prds folders. The folders are scanned recursively, so a device in a subfolder (e.g.
        `Switch OLED\\device.wvd`) appears too. Each device reports its DRM system and capabilities: security
        level, HDCP level, system id and device model. Pass a name to download_title as its ``cdm``.
        """
        from unshackle.core.cdm.loader import EXTRA_DEVICES, find_device

        collected: dict[str, dict[str, Any]] = {}

        def note(name: str, source: str) -> None:
            entry = collected.setdefault(name, {"name": name, "sources": []})
            if source not in entry["sources"]:
                entry["sources"].append(source)

        def walk(value: Any) -> None:
            if isinstance(value, str):
                note(value, "config")
            elif isinstance(value, dict):
                for v in value.values():
                    walk(v)
            elif isinstance(value, (list, tuple)):
                for v in value:
                    walk(v)

        walk(config.cdm)
        for entry in config.remote_cdm or []:
            if isinstance(entry, dict) and entry.get("name"):
                note(str(entry["name"]), "remote")
        for name in EXTRA_DEVICES:
            note(name, "registered")
        for directory in (config.directories.wvds, config.directories.prds):
            try:
                for path in directory.rglob("*"):
                    if path.is_file() and path.suffix.lower() in (".wvd", ".prd"):
                        note(path.stem, "folder")
            except OSError:
                pass

        cdms: list[dict[str, Any]] = []
        for name in sorted(collected):
            entry = dict(collected[name])
            device = find_device(name)
            if device is not None:
                entry["system"] = device.system
                source = device.source
                if isinstance(source, Path):
                    entry.update(_parse_cdm_file(source))
                elif isinstance(source, dict):
                    # a remote_cdm entry: its capabilities are what the entry declares
                    entry["security_level"] = source.get("Security Level", source.get("security_level"))
                    entry["system_id"] = source.get("System ID", source.get("system_id"))
                    entry["device_model"] = source.get("Device Name", source.get("device_name"))
                    entry["hdcp_level"] = None
            cdms.append(entry)
        return {"count": len(cdms), "cdms": cdms}

    @server.tool()
    def parse_cdm(path: str) -> dict[str, Any]:
        """Parse one CDM device file (.wvd or .prd) and report its capabilities, mirroring `unshackle wvd parse`.

        Reads the file with the parsers the CLI uses — pywidevine for .wvd, pyplayready for .prd — so every
        value is the device's real one: DRM system, security level, HDCP level, system id, device model, plus
        the device flags, private key, client id and VMP the file carries.
        """
        file = Path(path)
        if not file.is_file():
            raise ToolError(f"CDM file not found: {path}")
        if file.suffix.lower() not in (".wvd", ".prd"):
            raise ToolError(f"Unsupported CDM file '{file.suffix}'; expected .wvd (Widevine) or .prd (PlayReady).")
        return _parse_cdm_file(file)

    @server.tool()
    async def list_download_jobs(service: str | None = None, status: str | None = None) -> dict[str, Any]:
        """List the download jobs, newest first, with their kind, status and live progress.

        In-process mode lists this server's jobs (an in-memory registry: they live as long as this MCP
        server does); daemon mode lists the daemon's jobs (``list_jobs``), so they survive an MCP restart.
        Filter by ``service`` tag or ``status`` (running, completed, error, stopped — the daemon's own
        statuses, e.g. queued/done/failed, are mapped onto these and kept in ``daemon_status``). A running
        job reports its ``phase``, ``progress`` (0-100), tracks completed and the files written so far; a
        finished one carries its final ``result`` in ``get_download_job``.
        """
        if daemon is not None:
            try:
                daemon_jobs = await daemon.list_jobs()
            except Exception as e:  # noqa: BLE001 - a daemon failure (DaemonError or transport) reports as a tool error
                raise ToolError(f"Could not list the daemon's jobs: {e}") from e
            jobs = [_job_info_to_dict(info) for info in daemon_jobs]
        else:
            jobs = [job.to_dict() for job in registry.list()]
        if service:
            jobs = [job for job in jobs if job.get("service") == service]
        if status:
            jobs = [job for job in jobs if status in (job.get("status"), job.get("daemon_status"))]
        jobs.sort(key=lambda job: job.get("started_at") or 0, reverse=True)
        return {"count": len(jobs), "jobs": jobs}

    @server.tool()
    async def get_download_job(job_id: str) -> dict[str, Any]:
        """The full state of one download job: its status, live progress, request params and final result.

        In-process mode reads this server's registry; daemon mode queries the daemon (``get_job``), so a
        job outlives the MCP server that launched it. Poll this with the ``job_id`` download_title returned
        to follow a download; cancel it with cancel_download.
        """
        if daemon is not None:
            try:
                info = await daemon.get_job(job_id)
            except Exception as e:  # noqa: BLE001 - the daemon answers an unknown id with a DaemonError
                raise ToolError(f"Could not read job '{job_id}' from the daemon: {e}") from e
            if info is None:
                raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
            return _job_info_to_dict(info)
        job = registry.get(job_id)
        if job is None:
            raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
        return job.to_dict(full=True)

    @server.tool()
    async def cancel_download(job_id: str) -> dict[str, Any]:
        """Cancel a running download job, the way Ctrl+C stops one.

        In-process mode sets the job's cancel flag: its progress sink honors it at the next checkpoint,
        flipping the process-wide cancel the download machinery reads, and the run stops like the CLI's
        Ctrl+C does. Note that in-process jobs share that process-wide cancel, so cancelling one job may
        also stop other jobs running concurrently in the same server. Daemon mode cancels on the daemon
        (``cancel``); the daemon-managed job stops at its next checkpoint. Returns whether the request
        was accepted.
        """
        if daemon is not None:
            try:
                await daemon.cancel(job_id)
            except Exception as e:  # noqa: BLE001 - a daemon cancel failure is reported, not raised raw
                raise ToolError(f"Could not cancel job '{job_id}' on the daemon: {e}") from e
            return {
                "job_id": job_id,
                "cancelled": True,
                "execution": "daemon",
                "message": "Cancellation requested on the daemon; the running download will stop at its next "
                "checkpoint.",
            }
        job = registry.get(job_id)
        if job is None:
            raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
        if job.status != "running":
            return {
                "job_id": job_id,
                "status": job.status,
                "cancelled": False,
                "execution": "in-process",
                "message": f"The job is already {job.status}, so there is nothing to cancel.",
            }
        registry.request_cancel(job_id)
        # Nudge the download machinery now, so the stop does not wait for the job's next progress update.
        RunCancel.pressed = True
        DOWNLOAD_CANCELLED.set()
        return {
            "job_id": job_id,
            "status": "running",
            "cancelled": True,
            "execution": "in-process",
            "message": "Cancellation requested; the running download will stop at its next checkpoint.",
        }

    @server.tool()
    async def retry_job(job_id: str) -> dict[str, Any]:
        """Re-run a download job with its stored request params, resuming with skip_existing semantics.

        In-process mode registers a new job in this server's registry with the original job's params
        (``skip_existing`` on, so files a previous run already downloaded are skipped rather than refetched)
        and runs it in a worker thread; daemon mode re-submits the original job's argv (or rebuilds it from
        its params) with ``--skip-existing``. This is how a failed, stopped or interrupted job is resumed;
        monitor the new job with get_download_job like any other.
        """
        if daemon is not None:
            try:
                info = await daemon.get_job(job_id)
            except Exception as e:  # noqa: BLE001 - the daemon answers an unknown id with a DaemonError
                raise ToolError(f"Could not read job '{job_id}' from the daemon: {e}") from e
            if info is None:
                raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
            data = _job_info_fields(info)
            params = dict(data.get("params") or {})
            params["skip_existing"] = True
            kind = str(data.get("kind") or "download")
            argv = data.get("argv")
            if isinstance(argv, (list, tuple)) and argv:
                new_argv = [str(token) for token in argv]
                if "--skip-existing" not in new_argv:
                    new_argv.append("--skip-existing")
                options: dict[str, Any] = {}
            else:
                service, title_id = data.get("service"), data.get("title_id")
                if not service or not title_id:
                    raise ToolError(
                        f"Job '{job_id}' does not carry enough information to retry (no service/title_id or argv)."
                    )
                flag_args, options = _dl_flags(params)
                if kind == "import":
                    new_argv = ["import", str(params.get("import_file") or ""), *flag_args]
                else:
                    new_argv = ["dl", str(service), str(title_id), *flag_args]
            submitted = await daemon.submit(new_argv, options=options or None)
            if kind == "import":
                service = str(data.get("service") or "")
                title_id = str(data.get("title_id") or "")
            else:
                service = str(data.get("service") or new_argv[1])
                title_id = str(data.get("title_id") or new_argv[2])
            return _daemon_submit_response(
                submitted,
                daemon,
                kind,
                service,
                title_id,
                f"Retry of job {job_id} with skip_existing",
            )

        original = registry.get(job_id)
        if original is None:
            raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
        params = dict(original.params)
        # Resume semantics: keep what the previous run already downloaded.
        params["skip_existing"] = True
        job = registry.create(original.service, original.title_id, params, kind=original.kind)
        _start_job(job, registry)
        return _job_response(
            job,
            f"Retry of job {job_id} with skip_existing started as a background job in this server process. "
            f"Monitor it with get_download_job(job_id='{job.job_id}') or list_download_jobs(); "
            f"stop it with cancel_download(job_id='{job.job_id}').",
        )

    @server.tool()
    def list_downloads(service: str | None = None) -> dict[str, Any]:
        """List the titles in the completion archive dl --skip-existing reads, mirroring `unshackle archive list`.

        Each entry is a finished title variant with its service, id, quality, range and codec. Filter by ``service``.
        """
        from unshackle.commands.archive import receipt_service
        from unshackle.core.download_archive import DownloadArchive

        try:
            entries = DownloadArchive(config.directories.cache).entries()
        except OSError as e:
            raise ToolError(f"Could not use the completion archive ({e})") from e
        if service:
            service = receipt_service(service, entries)
            entries = [entry for entry in entries if entry.service.casefold() == service.casefold()]
        downloads = [
            {
                "service": entry.service,
                "title_id": str(entry.title_id),
                "quality": entry.quality,
                "range": entry.range,
                "codec": entry.codec,
                "name": entry.name,
            }
            for entry in entries
        ]
        return {"count": len(downloads), "downloads": downloads}

    @server.tool()
    def remove_download(service: str, title_id: str) -> dict[str, Any]:
        """Remove a title from the completion archive, so dl --skip-existing downloads it again.

        Mirrors `unshackle archive remove`. ``service`` and ``title_id`` come from list_downloads.
        """
        from unshackle.commands.archive import receipt_service
        from unshackle.core.download_archive import DownloadArchive

        try:
            receipts = DownloadArchive(config.directories.cache)
            tag = receipt_service(service, receipts.entries())
            removed = receipts.remove(tag, title_id)
        except OSError as e:
            raise ToolError(f"Could not use the completion archive ({e})") from e
        if not removed:
            raise ToolError(f"No receipt of {title_id} on {tag}")
        return {"service": tag, "title_id": title_id, "removed": removed}

    @server.tool()
    def get_file_info(path: str) -> dict[str, Any]:
        """Media metadata of one file, or of every media file in a directory.

        Reports path, size, container format, duration, resolution, video/audio/subtitle codecs and tracks, from
        ffprobe and MediaInfo. Mirrors the file listing a download_title returns, for any path on disk.
        """
        target = Path(path)
        if not target.exists():
            raise ToolError(f"Path not found: {path}")
        if target.is_dir():
            suffixes = {
                ".mkv",
                ".mp4",
                ".m4v",
                ".mov",
                ".avi",
                ".webm",
                ".ts",
                ".m2ts",
                ".mp3",
                ".flac",
                ".m4a",
                ".aac",
                ".wav",
                ".ogg",
                ".opus",
            }
            files = sorted(f for f in target.iterdir() if f.is_file() and f.suffix.lower() in suffixes)
            return {"path": str(target), "count": len(files), "files": [file_details(f) for f in files]}
        if target.is_file():
            return file_details(target)
        raise ToolError(f"Path is neither a file nor a directory: {path}")

    @server.tool()
    def get_config() -> dict[str, Any]:
        """The effective unshackle config with secret-looking keys redacted, for context about the running server."""
        from unshackle.core.api.handlers import redact_config

        return {
            "config_path": str(config_module.config_path) if config_module.config_path else None,
            "cdm": redact_config(config.cdm),
            "dl": redact_config(config.dl),
            "downloads_dir": str(config.directories.downloads),
            "wvds_dir": str(config.directories.wvds),
            "prds_dir": str(config.directories.prds),
        }

    @server.tool()
    def set_config(key: str, value: Any = None, unset: bool = False) -> dict[str, Any]:
        """Set or unset a configuration value in the unshackle.yaml, mirroring `unshackle cfg`.

        ``key`` is a dotted path (e.g. ``directories.downloads`` or ``services.ATVP.preferences.language``).
        Provide ``value`` to set it, or ``unset=True`` to remove it. The running server reloads the config, so the
        change takes effect immediately.
        """
        import ast

        from ruamel.yaml import YAML

        from unshackle.core.config import get_config_path

        if value is not None and unset:
            raise ToolError("You cannot set a value and unset at the same time.")
        if value is None and not unset:
            raise ToolError("Provide a value to set, or unset=True to remove the key.")

        if isinstance(value, str):
            try:
                value = ast.literal_eval(value)
            except (ValueError, SyntaxError):
                value = ast.literal_eval(value.title()) if value.lower() in ("true", "false") else value

        config_path = get_config_path() or config.directories.user_configs / config.filenames.root_config
        yaml = YAML()
        yaml.default_flow_style = False
        data = yaml.load(config_path) if config_path.exists() else None
        if not data:
            data = {}

        key_items = key.split(".")
        parent_data = data
        for part in key_items[:-1]:
            child = parent_data.get(part) if isinstance(parent_data, dict) else None
            if not isinstance(child, dict):
                child = {}
                parent_data[part] = child
            parent_data = child
        leaf = key_items[-1]
        if unset:
            if not isinstance(parent_data, dict) or leaf not in parent_data:
                raise ToolError(f"Key '{key}' does not exist in the config.")
            del parent_data[leaf]
        else:
            parent_data[leaf] = value

        config_path.parent.mkdir(parents=True, exist_ok=True)
        # ruamel's dump-to-Path can emit a platform encoding (e.g. cp1252), which load_yaml's utf8 read rejects.
        # Dump to an explicitly UTF-8 file object so the rewritten config stays valid UTF-8 for every reader.
        with open(config_path, "w", encoding="utf-8", newline="") as handle:
            yaml.dump(data, handle)
        _apply_config(config_path)
        return {"config_path": str(config_path), "key": key, "unset": unset, "value": None if unset else value}

    @server.tool()
    def reload_services(tags: list[str] | None = None) -> dict[str, Any]:
        """Re-import service modules so edits to a Services/<TAG>/__init__.py take effect without restarting
        the server. Uses the core's service-reload path (sys.modules invalidation + re-import), so the next
        list_titles / download_title call runs the new code. Pass ``tags`` to reload only some services;
        without it, every discovered service reloads. Returns the reloaded tags and any load errors.
        """
        from unshackle.core.services import Services, failed_tags
        from unshackle.core.services import reload_services as core_reload

        wanted = list(tags) if tags else Services.get_tags()
        errors = core_reload(wanted)
        failed = failed_tags(errors)
        reloaded = [tag for tag in wanted if tag not in failed]
        return {"reloaded": reloaded, "requested": wanted, "load_errors": errors}

    @server.tool()
    def clear_cache() -> dict[str, Any]:
        """Clear the request/title caches so the next list or download refetches from the service.

        Mirrors the API's clear-cache: empties the cache directory (keeping the completion archive and any
        running download's task dirs) and reports what was freed. The service modules themselves stay loaded —
        use reload_services to re-import them.
        """
        from unshackle.commands.env import clear_directory

        files_removed, freed_bytes = clear_directory(config.directories.cache)
        return {
            "cleared": True,
            "cache_dir": str(config.directories.cache),
            "files_removed": files_removed,
            "freed_bytes": freed_bytes,
        }

    @server.tool()
    def check_environment() -> dict[str, Any]:
        """Check the binary dependencies the way `unshackle env check` does: which tools are installed and their versions.

        Returns each dependency with its category, whether it is required, whether it is installed, its path and
        version, plus a summary of the required ones that are missing.
        """
        from unshackle.commands.env import get_dependencies
        from unshackle.core import binaries

        dependencies: list[dict[str, Any]] = []
        all_required_installed = True
        missing_required: list[str] = []
        total_installed = 0
        for dep in get_dependencies():
            binary = dep["binary"]
            installed = bool(binary)
            if installed:
                total_installed += 1
            elif dep["required"]:
                all_required_installed = False
                missing_required.append(dep["name"])
            entry: dict[str, Any] = {
                "name": dep["name"],
                "category": dep["cat"],
                "required": dep["required"],
                "purpose": dep["desc"],
                "installed": installed,
                "path": str(binary) if binary else None,
            }
            if installed:
                entry["version"] = binaries.binary_version(binary)
            dependencies.append(entry)
        return {
            "dependencies": dependencies,
            "total": len(dependencies),
            "installed": total_installed,
            "all_required_installed": all_required_installed,
            "missing_required": missing_required,
        }

    return server


@click.command(
    short_help="Run an MCP (Model Context Protocol) STDIO server exposing Unshackle as tools.",
    context_settings=context_settings,
)
@click.option(
    "--config",
    "config_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Use another unshackle.yaml instead of the default config.",
)
@click.option(
    "--cdm-file",
    "cdm_file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Register a CDM device file (.wvd/.prd) outside the standard wvds/prds folders as the default CDM.",
)
@click.option(
    "--daemon",
    "daemon_addr",
    type=str,
    default=None,
    help=(
        "Delegate the long-running work (download_title, import_export) to an unshackle daemon at this "
        "address (e.g. http://127.0.0.1:8384): the MCP server still runs locally over STDIO, but downloads "
        "run as daemon-managed jobs instead of in this process. Defaults to the base CLI's --daemon "
        "(ctx.obj['daemon']) when that is set; without any address the work runs in-process."
    ),
)
@click.pass_context
def mcp(ctx: click.Context, config_path: Path | None, cdm_file: Path | None, daemon_addr: str | None) -> None:
    """
    Run an MCP (Model Context Protocol) STDIO server exposing Unshackle as tools.

    \b
    The server speaks JSON-RPC 2.0 over STDIO: stdout carries only the wire, while logs go to stderr and
    the Rich console is silenced. It exposes the CLI as MCP tools - list_services, search_titles, list_titles,
    list_tracks, download_title, import_export, list_cdms, parse_cdm, list_download_jobs, get_download_job,
    cancel_download, retry_job, list_downloads, remove_download, get_file_info, get_config, set_config,
    reload_services, clear_cache and check_environment - for LLMs and AI harnesses to drive.

    \b
    Downloads run as background jobs in TWO modes. By default (no daemon address) the work runs IN this
    process: download_title and import_export register a job in an in-memory registry and return
    immediately while asyncio.to_thread runs the download on a worker thread of the server. With a daemon
    address (--daemon here, or the base CLI's --daemon), the same tools delegate instead: they build a CLI
    argv (e.g. ["dl", service, title_id, ...options]) and submit it to the daemon, and the job tools query
    and act on the daemon (get_job / list_jobs / cancel) - the heavy work then runs in isolated
    daemon-managed jobs, not in the MCP process. Concurrent downloads are supported in both modes.

    \b
    --config swaps in another unshackle.yaml. --cdm-file registers a CDM device file that lives outside the
    standard wvds/prds folders, and makes it the default CDM for downloads.
    """
    debug = bool(ctx.parent.params.get("debug")) if ctx.parent else False

    # Headless: logs to stderr and the Rich console silenced, so stdout stays pure JSON-RPC.
    logging.basicConfig(
        force=True,
        level=logging.DEBUG if debug else logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stderr,
    )
    console.quiet = True
    set_prompt_handler(_headless_prompt)
    set_notice_handler(_headless_notice)

    if config_path:
        _apply_config(config_path)
    if cdm_file:
        name = cdm_file.stem
        register_device(name, cdm_file)
        config.cdm["default"] = name
        log.info(f"Registered CDM device '{name}' from {cdm_file} as the default CDM")

    # A daemon address (the --daemon option, else the base CLI's ctx.obj["daemon"]) selects daemon mode;
    # without one the long-running work runs in this process.
    daemon = _resolve_daemon_client(ctx, daemon_addr)
    log.info(
        "MCP mode: daemon-delegated (long-running work goes to the daemon)"
        if daemon is not None
        else "MCP mode: in-process (long-running work runs in this server process)"
    )

    server = _build_server(daemon)
    try:
        server.run("stdio")
    finally:
        _close_daemon(daemon)


# The base CLI's generic daemon forwarding must NOT forward `mcp` wholesale: the server runs locally and
# delegates its long-running work internally (DaemonClient.submit), so it opts out of wholesale forwarding.
mcp.daemon_local = True  # type: ignore[attr-defined]

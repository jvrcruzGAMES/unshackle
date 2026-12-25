"""The `unshackle mcp` command: an MCP (Model Context Protocol) STDIO server that exposes Unshackle's
functions as tools for LLMs and AI harnesses.

Everything the CLI can do is reachable here: listing services, searching and listing titles, downloading
titles (with every `dl` option), importing an export, managing CDM devices, the completion archive, the
configuration and the environment. On top of the CLI surface the server adds what an LLM needs: a job
registry with progress and cancellation, and media-file metadata (duration, resolution, codecs, tracks).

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
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import click
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from unshackle.core import config as config_module
from unshackle.core.api.job_channel import JobProgress, apply_progress
from unshackle.core.cdm.loader import register_device
from unshackle.core.config import Config, config
from unshackle.core.console import console, set_notice_handler, set_prompt_handler
from unshackle.core.constants import context_settings

log = logging.getLogger("mcp")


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


@dataclass
class DownloadJob:
    """One tracked MCP download: its status, live progress and final result, for the job tools.

    ``progress`` is filled by the download's progress sink while the run is on a worker thread; the job tools
    read it on the event-loop thread, so both touch it under ``_JOBS_LOCK``.
    """

    job_id: str
    service: str
    title_id: str
    params: dict[str, Any]
    status: str = "running"
    progress: JobProgress = field(default_factory=JobProgress)
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    result: dict[str, Any] | None = None
    cancel_requested: bool = False

    def to_dict(self, full: bool = False) -> dict[str, Any]:
        """The job as JSON; ``full`` adds the request ``params`` and the final ``result``."""
        entry: dict[str, Any] = {
            "job_id": self.job_id,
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
            "finished_at": self.finished_at,
            "cancel_requested": self.cancel_requested,
        }
        if full:
            entry["params"] = self.params
            entry["result"] = self.result
        return entry


_JOBS: dict[str, DownloadJob] = {}
_JOBS_LOCK = threading.Lock()


def _new_job(service: str, title_id: str, params: dict[str, Any]) -> DownloadJob:
    """A fresh running job for ``service``/``title_id`` with the dl ``params`` it will run with."""
    return DownloadJob(job_id=uuid.uuid4().hex[:12], service=service, title_id=title_id, params=params)


def _number(value: Any) -> int | float | None:
    """An ffprobe/MediaInfo number (often a string) as int/float, or None when it is not numeric."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() else number


def _file_details(path: Path) -> dict[str, Any]:
    """The media metadata of one downloaded file: path, size, container format, duration, resolution, codecs.

    ffprobe (``-show_format -show_streams``) gives the container, duration and every stream (video/audio/subtitle
    codecs, resolution, channels); MediaInfo confirms the container format. Both are best-effort: a file that
    cannot be probed still reports its path and size.
    """
    import json
    import subprocess

    from unshackle.core import binaries

    details: dict[str, Any] = {"path": str(path)}
    try:
        details["size_bytes"] = path.stat().st_size
    except OSError:
        details["size_bytes"] = None

    probe: dict[str, Any] = {}
    if path.is_file() and binaries.FFProbe:
        try:
            run = subprocess.run(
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


def _run_download(
    service: str, title_id: str, params: dict[str, Any], job: DownloadJob | None = None
) -> dict[str, Any]:
    """One dl run on a worker thread, mirroring the API job's ``perform_download`` path.

    Returns the files written (each with its media metadata), the subtitles skipped and a download error, so the
    MCP client gets structured feedback instead of an exception. ``params`` holds the dl options by their API
    name. When ``job`` is given, the run is tracked in it: its status, live progress and final result.
    """
    from unshackle.commands.dl import dl
    from unshackle.core.api.handlers import DL_TRANSPORT_KEYS, instantiate_service
    from unshackle.core.dl_options import DL_OPTION_ALIASES, DL_OPTIONS
    from unshackle.core.launch import launch
    from unshackle.core.run_plan import PlanError, RunStopped, api_plan
    from unshackle.core.services import Services
    from unshackle.core.utils.service_params import cast_service_options

    def _finish(status: str, result: dict[str, Any]) -> dict[str, Any]:
        result.setdefault("job_id", job.job_id if job else None)
        result.setdefault("service", service)
        result.setdefault("title_id", title_id)
        if job is not None:
            with _JOBS_LOCK:
                job.status = status
                job.finished_at = time.time()
                job.result = result
        return result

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
        launch(ctx, {"client_argv": f"unshackle mcp: download {service} {title_id}"})
        dl_instance = dl(ctx=ctx, **ctx.params)
        if params.get("import_file"):
            from unshackle.core.import_service import ImportService

            service_instance = ImportService(ctx, service, title_id, params["import_file"])
        else:
            service_instance = instantiate_service(ctx, Services.load(service), title_id, params, DL_TRANSPORT_KEYS)
    except PlanError as exc:
        return _finish("error", {"files": [], "file_details": [], "skipped_subtitles": [], "error": str(exc)})
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - report setup failures to the client
        log.exception("Download setup failed")
        return _finish(
            "error",
            {"files": [], "file_details": [], "skipped_subtitles": [], "error": f"{type(exc).__name__}: {exc}"},
        )

    def _sink(update: dict[str, Any]) -> None:
        if job is None:
            return
        with _JOBS_LOCK:
            try:
                apply_progress(job.progress, update)
            except ValueError as e:
                log.warning("Ignoring a download progress update: %s", e)

    outcome = None
    try:
        outcome = dl_instance.result(
            service=service_instance,
            progress_sink=_sink,
            **{
                **ctx.params,
                "select_titles": ctx.params.get("select_titles", False),
                "list_": ctx.params.get("list_", False),
                "list_titles": ctx.params.get("list_titles", False),
            },
        )
    except RunStopped as exc:
        return _finish("stopped", {"files": [], "file_details": [], "skipped_subtitles": [], "error": exc.reason})
    except SystemExit as exc:
        if exc.code not in (0, None):
            return _finish(
                "error",
                {
                    "files": [],
                    "file_details": [],
                    "skipped_subtitles": [],
                    "error": f"Download exited with code {exc.code}.",
                },
            )
        outcome = dl_instance.outcome()
    except Exception as exc:  # noqa: BLE001 - report any download failure to the client
        log.exception("Download failed")
        return _finish(
            "error",
            {"files": [], "file_details": [], "skipped_subtitles": [], "error": f"{type(exc).__name__}: {exc}"},
        )

    error = None
    if outcome.error is not None:
        # dl.result() reports a download-worker failure in the outcome rather than raising it.
        error = str(outcome.error)
    result = {
        "job_id": job.job_id if job else None,
        "service": service,
        "title_id": title_id,
        "files": [str(p) for p in outcome.files],
        "file_details": [_file_details(Path(p)) for p in outcome.files],
        "skipped_subtitles": outcome.skipped_subtitles,
        "error": error,
    }
    return _finish("error" if error else "completed", result)


def _build_server() -> MCPServer:
    """The Unshackle MCP server with its tools registered."""
    server = MCPServer(
        name="unshackle",
        instructions=(
            "Unshackle exposes streaming-service title search and download as tools. Use list_services to see the "
            "services, search_titles to find a title id, list_titles to see a title's episodes, and download_title "
            "to download it. Pass cdm to download_title to pick a CDM device by name (see list_cdms), or cdm_file "
            "to register one on the fly. Track a download with get_download_job and stop it with cancel_download. "
            "Other tools: import_export, list_downloads, remove_download, get_file_info, get_config, set_config, "
            "check_environment."
        ),
    )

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
        precedence over ``options`` for the same option. Returns the job id, the files written with their media
        metadata, the subtitles skipped, and a download error if one occurred.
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

        job = _new_job(tag, title_id, params)
        with _JOBS_LOCK:
            _JOBS[job.job_id] = job
        return await asyncio.to_thread(_run_download, tag, title_id, params, job)

    @server.tool()
    async def import_export(
        export_file: str,
        title_id: str | None = None,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Reconstruct a download (download, decrypt, mux) from an --export JSON file, without re-contacting the service.

        Mirrors `unshackle import`. ``export_file`` is the path to the export JSON. ``title_id`` optionally picks
        which title of the export to rebuild (the first by default). ``options`` carries any dl options by their
        API name. Returns the job id, the files written with their media metadata, and a download error if one occurred.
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

        job = _new_job(service_tag, resolved_title, params)
        with _JOBS_LOCK:
            _JOBS[job.job_id] = job
        return await asyncio.to_thread(_run_download, service_tag, resolved_title, params, job)

    @server.tool()
    def list_cdms() -> dict[str, Any]:
        """List the CDM device names download_title can use, from the config, --cdm-file registrations and folders."""
        from unshackle.core.cdm.loader import EXTRA_DEVICES

        names: set[str] = set()

        def walk(value: Any) -> None:
            if isinstance(value, str):
                names.add(value)
            elif isinstance(value, dict):
                for v in value.values():
                    walk(v)
            elif isinstance(value, (list, tuple)):
                for v in value:
                    walk(v)

        walk(config.cdm)
        for entry in config.remote_cdm or []:
            if isinstance(entry, dict) and entry.get("name"):
                names.add(str(entry["name"]))
        names |= set(EXTRA_DEVICES)
        for directory in (config.directories.wvds, config.directories.prds):
            try:
                names.update(p.stem for p in directory.iterdir() if p.is_file())
            except OSError:
                pass
        return {"cdms": sorted(names)}

    @server.tool()
    def list_download_jobs(service: str | None = None, status: str | None = None) -> dict[str, Any]:
        """List the download jobs this MCP server has run, newest first, with their status and live progress.

        Filter by ``service`` tag or ``status`` (running, completed, error, stopped). A running job reports its
        ``phase``, ``progress`` (0-100), tracks completed and the files written so far.
        """
        with _JOBS_LOCK:
            jobs = [job.to_dict() for job in _JOBS.values()]
        if service:
            jobs = [job for job in jobs if job["service"] == service]
        if status:
            jobs = [job for job in jobs if job["status"] == status]
        jobs.sort(key=lambda job: job["started_at"], reverse=True)
        return {"count": len(jobs), "jobs": jobs}

    @server.tool()
    def get_download_job(job_id: str) -> dict[str, Any]:
        """The full state of one download job: its status, live progress, request params and final result.

        Poll this with the ``job_id`` download_title returned to follow a download; cancel it with cancel_download.
        """
        with _JOBS_LOCK:
            job = _JOBS.get(job_id)
            if job is None:
                raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
            return job.to_dict(full=True)

    @server.tool()
    def cancel_download(job_id: str) -> dict[str, Any]:
        """Cancel a running download job, the way Ctrl+C stops one.

        The cancellation is process-global, as the CLI's is: it stops the download that is running now. Returns
        whether the job was running and the request was accepted.
        """
        from unshackle.core.constants import DOWNLOAD_CANCELLED, RunCancel

        with _JOBS_LOCK:
            job = _JOBS.get(job_id)
            if job is None:
                raise ToolError(f"Unknown job '{job_id}'; call list_download_jobs to see the jobs.")
            if job.status != "running":
                return {
                    "job_id": job_id,
                    "status": job.status,
                    "cancelled": False,
                    "message": f"The job is already {job.status}, so there is nothing to cancel.",
                }
            RunCancel.pressed = True
            DOWNLOAD_CANCELLED.set()
            job.cancel_requested = True
        return {
            "job_id": job_id,
            "status": "running",
            "cancelled": True,
            "message": "Cancellation requested; the running download will stop at its next checkpoint.",
        }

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
                ".mkv", ".mp4", ".m4v", ".mov", ".avi", ".webm", ".ts", ".m2ts",
                ".mp3", ".flac", ".m4a", ".aac", ".wav", ".ogg", ".opus",
            }
            files = sorted(f for f in target.iterdir() if f.is_file() and f.suffix.lower() in suffixes)
            return {"path": str(target), "count": len(files), "files": [_file_details(f) for f in files]}
        if target.is_file():
            return _file_details(target)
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

        from unshackle.core.config import get_config_path
        from ruamel.yaml import YAML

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
@click.pass_context
def mcp(ctx: click.Context, config_path: Path | None, cdm_file: Path | None) -> None:
    """
    Run an MCP (Model Context Protocol) STDIO server exposing Unshackle as tools.

    \b
    The server speaks JSON-RPC 2.0 over STDIO: stdout carries only the wire, while logs go to stderr and
    the Rich console is silenced. It exposes the CLI as MCP tools - list_services, search_titles, list_titles,
    download_title, import_export, list_cdms, list_download_jobs, get_download_job, cancel_download,
    list_downloads, remove_download, get_file_info, get_config, set_config and check_environment - for LLMs
    and AI harnesses to drive.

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

    server = _build_server()
    server.run("stdio")
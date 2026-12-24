"""The `unshackle mcp` command: an MCP (Model Context Protocol) STDIO server that exposes Unshackle's
functions — listing services, searching titles, downloading titles — as tools for LLMs and AI harnesses.

The server speaks JSON-RPC 2.0 over STDIO, so stdout carries only the wire: logs and Rich output go to stderr
or are silenced, as `unshackle serve --quiet` does. `--config` swaps in another unshackle.yaml, and
`--cdm-file` registers a CDM device file that lives outside the standard wvds/prds folders.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path
from typing import Any

import click
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from unshackle.core import config as config_module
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


def _run_download(service: str, title_id: str, params: dict[str, Any]) -> dict[str, Any]:
    """One dl run on a worker thread, mirroring the API job's ``perform_download`` path.

    Returns the files written, the subtitles skipped and a download error, so the MCP client gets structured
    feedback instead of an exception. ``params`` holds the dl options by their API name.
    """
    from unshackle.commands.dl import dl
    from unshackle.core.api.handlers import DL_TRANSPORT_KEYS, instantiate_service
    from unshackle.core.launch import launch
    from unshackle.core.run_plan import RunStopped, api_plan
    from unshackle.core.services import Services

    ctx = api_plan(params).context(dl.cli, service)
    launch(ctx, {"client_argv": f"unshackle mcp: download {service} {title_id}"})
    dl_instance = dl(ctx=ctx, **ctx.params)
    service_instance = instantiate_service(ctx, Services.load(service), title_id, params, DL_TRANSPORT_KEYS)

    outcome = None
    try:
        outcome = dl_instance.result(
            service=service_instance,
            **{**ctx.params, "select_titles": False, "list_": False, "list_titles": False},
        )
    except RunStopped as exc:
        return {"files": [], "skipped_subtitles": [], "error": exc.reason}
    except SystemExit as exc:
        if exc.code not in (0, None):
            return {"files": [], "skipped_subtitles": [], "error": f"Download exited with code {exc.code}."}
        outcome = dl_instance.outcome()
    except Exception as exc:  # noqa: BLE001 - report any download failure to the client
        log.exception("Download failed")
        return {"files": [], "skipped_subtitles": [], "error": f"{type(exc).__name__}: {exc}"}

    error = None
    if outcome.error is not None:
        # dl.result() reports a download-worker failure in the outcome rather than raising it.
        error = str(outcome.error)
    return {
        "files": [str(p) for p in outcome.files],
        "skipped_subtitles": outcome.skipped_subtitles,
        "error": error,
    }


def _build_server() -> MCPServer:
    """The Unshackle MCP server with its tools registered."""
    server = MCPServer(
        name="unshackle",
        instructions=(
            "Unshackle exposes streaming-service title search and download as tools. Use list_services to see the "
            "services, search_titles to find a title id, and download_title to download it. Pass cdm to "
            "download_title to pick a CDM device by name (see list_cdms)."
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
        results = await asyncio.to_thread(run_service_search, data, tag, query)
        return {"service": tag, "query": query, "count": len(results), "results": results}

    @server.tool()
    async def download_title(
        service: str,
        title_id: str,
        cdm: str | None = None,
        quality: list[int] | None = None,
        lang: list[str] | None = None,
        output_dir: str | None = None,
        profile: str | None = None,
        service_params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Download a title from a service, decrypting and muxing it with the configured CDM.

        ``cdm`` picks the CDM device by name (see list_cdms); without it the service's configured device is used.
        ``quality`` is a list of heights (e.g. [1080, 720]), ``lang`` a list of language tags. ``service_params``
        carries the service's own click options (e.g. ITUNES ``{"region": "br", "device": "windows"}``). Returns the
        files written, the subtitles skipped, and a download error if one occurred.
        """
        from unshackle.core.api.handlers import validate_service

        tag = validate_service(service)
        if not tag:
            raise ToolError(f"Unknown service '{service}'; call list_services to see the services.")
        params: dict[str, Any] = {}
        if cdm:
            params["cdm"] = cdm
        if quality:
            params["quality"] = quality
        if lang:
            params["lang"] = lang
        if output_dir:
            params["output_dir"] = output_dir
        if profile:
            params["profile"] = profile
        if service_params:
            params["service_params"] = service_params
        return await asyncio.to_thread(_run_download, tag, title_id, params)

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
    the Rich console is silenced. It exposes list_services, search_titles, download_title, list_cdms and
    get_config as MCP tools, for LLMs and AI harnesses to drive.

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

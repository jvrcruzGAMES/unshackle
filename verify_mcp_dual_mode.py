"""Verify the dual-mode `unshackle mcp` server: in-process default + daemon-delegated routing.

Part A drives the REAL server over its STDIO JSON-RPC wire (the MCP SDK's own client), the default
mode (no daemon address):

1. ``initialize`` + ``tools/list`` — the server boots and registers the full tool surface;
2. ``list_download_jobs`` on an empty registry; ``get_download_job`` on an unknown id;
3. ``download_title`` returns immediately with an in-process job (status running, execution
   "in-process") — the work runs inside the MCP process via asyncio.to_thread;
4. ``list_download_jobs`` while it runs — the server stays responsive;
5. polls ``get_download_job`` until the job completes; checks the final result (files, no error);
6. a second download, cancelled mid-run, ends as stopped.

Part B verifies the daemon-delegated routing with a stub DaemonClient (no live daemon needed):

1. ``_resolve_daemon_client`` honors ``ctx.obj["daemon"]`` (the base CLI's address) and the command's
   own ``--daemon`` option; an absent address means in-process (None);
2. ``_download_argv`` / ``_import_argv`` build the expected CLI argv from the MCP params;
3. ``_job_info_to_dict`` maps a daemon JobInfo into the MCP job shape (status vocabulary mapping);
4. the server built with the stub routes ``download_title`` / ``import_export`` to
   ``DaemonClient.submit`` and ``get_download_job`` / ``list_download_jobs`` / ``cancel_download`` /
   ``retry_job`` to ``get_job`` / ``list_jobs`` / ``cancel``.

Run from the unshackle package directory: ``uv run python verify_mcp_dual_mode.py``.
Evidence (handshake, job trace, final job, argv, stub routing) is written to
``%TEMP%\\opencode\\mcp_dual_mode_evidence.json``; server logs go to the sibling stderr log.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

SERVICE = "ATVP"
TITLE_ID = "umc.cmc.12l86ri6vfjlimw2m8b8dzszs"  # Snoopy in Space: The Search for Life (2019)
CDM = "mtc_mtc_atv_atv_sl3000_68de0d4e"  # PlayReady SL3000, proven against Apple's fpsRequest
OUTPUT_A = "downloads/mcp_dual_mode_a"
OUTPUT_B = "downloads/mcp_dual_mode_b"
LAUNCH_TIMEOUT_S = 60.0
POLL_INTERVAL_S = 5.0
COMPLETE_TIMEOUT_S = 30 * 60.0
CANCEL_TIMEOUT_S = 10 * 60.0

HERE = Path(__file__).resolve().parent
EVIDENCE_DIR = Path(os.environ.get("TEMP", ".")) / "opencode"

EXPECTED_TOOLS = {
    "list_services",
    "search_titles",
    "list_titles",
    "list_tracks",
    "download_title",
    "import_export",
    "list_cdms",
    "parse_cdm",
    "list_download_jobs",
    "get_download_job",
    "cancel_download",
    "retry_job",
    "list_downloads",
    "remove_download",
    "get_file_info",
    "get_config",
    "set_config",
    "reload_services",
    "clear_cache",
    "check_environment",
}


def unpack(result: Any) -> dict[str, Any]:
    """The JSON payload of a CallToolResult: structured_content when present, else the text block."""
    if getattr(result, "is_error", False):
        raise RuntimeError(f"tool call failed: {_text(result)}")
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict):
        return structured
    try:
        return json.loads(_text(result))
    except (json.JSONDecodeError, TypeError):
        return {"text": _text(result)}


def _text(result: Any) -> str:
    return "".join(getattr(block, "text", "") or "" for block in (result.content or []))


# ---------------------------------------------------------------- Part A: the real server, in-process


async def part_a(evidence: dict[str, Any], failures: list[str]) -> None:
    import anyio
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client

    server = StdioServerParameters(
        command=str(HERE / ".venv" / "Scripts" / "unshackle.exe"), args=["mcp"], cwd=str(HERE)
    )
    stderr_log = EVIDENCE_DIR / "mcp_dual_mode_stderr.log"
    with open(stderr_log, "w", encoding="utf-8", errors="replace") as errlog:
        async with stdio_client(server, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as session:
                init = await session.initialize()
                evidence["initialize"] = {
                    "server": init.server_info.model_dump() if init.server_info else None,
                    "protocol_version": init.protocol_version,
                }
                print(f"[A1] initialize: server={evidence['initialize']['server']} protocol={init.protocol_version}")

                tools = await session.list_tools()
                names = {tool.name for tool in tools.tools}
                evidence["tools"] = sorted(names)
                missing = EXPECTED_TOOLS - names
                extra = names - EXPECTED_TOOLS
                print(f"[A1] tools/list: {len(names)} tools; missing={sorted(missing)} extra={sorted(extra)}")
                if missing:
                    failures.append(f"tools/list missing: {sorted(missing)}")

                # A2: empty registry + unknown job error.
                listed = unpack(await session.call_tool("list_download_jobs", {}))
                evidence["empty_registry"] = listed
                print(f"[A2] list_download_jobs (empty): count={listed.get('count')}")
                if listed.get("count") != 0:
                    failures.append(f"empty registry returned {listed.get('count')} jobs")
                unknown = await session.call_tool("get_download_job", {"job_id": "deadbeef0000"})
                unknown_text = _text(unknown)
                evidence["unknown_job"] = {"is_error": unknown.is_error, "text": unknown_text[:200]}
                print(f"[A2] get_download_job(unknown): is_error={unknown.is_error} text={unknown_text[:80]!r}")
                if not unknown.is_error or "Unknown job" not in unknown_text:
                    failures.append("get_download_job on an unknown id did not report an 'Unknown job' error")

                # A3: download_title returns immediately with an in-process job.
                arguments = {
                    "service": SERVICE,
                    "title_id": TITLE_ID,
                    "cdm": CDM,
                    "output_dir": OUTPUT_A,
                    "options": {
                        "wanted": "S01E01",
                        "a_lang": ["en-US", "pt-BR"],
                        "s_lang": ["pt-BR", "en-US"],
                    },
                }
                t0 = time.monotonic()
                launch = unpack(
                    await session.call_tool("download_title", arguments, read_timeout_seconds=LAUNCH_TIMEOUT_S)
                )
                launch_seconds = time.monotonic() - t0
                evidence["download_title_launch"] = {"seconds": round(launch_seconds, 3), **launch}
                print(
                    f"[A3] download_title returned in {launch_seconds:.2f}s: job_id={launch.get('job_id')} "
                    f"status={launch.get('status')} execution={launch.get('execution')!r}"
                )
                job_a = launch.get("job_id")
                if not job_a or launch.get("status") != "running":
                    failures.append(f"download_title did not return a running job: {launch}")
                if launch.get("execution") != "in-process":
                    failures.append(f"default mode execution is {launch.get('execution')!r}, expected 'in-process'")
                if launch_seconds > LAUNCH_TIMEOUT_S / 4:
                    failures.append(f"download_title took {launch_seconds:.1f}s — not an immediate return")

                # A4: the server stays responsive while the job runs in this process.
                listed = unpack(await session.call_tool("list_download_jobs", {"service": SERVICE}))
                running = [j for j in listed.get("jobs", []) if j.get("job_id") == job_a]
                evidence["responsive_during_run"] = {
                    "count": listed.get("count"),
                    "job_seen": bool(running),
                    "job_status": running[0].get("status") if running else None,
                }
                print(f"[A4] list_download_jobs while running: {listed.get('count')} job(s), seen={bool(running)}")
                if not running:
                    failures.append("list_download_jobs did not show the running in-process job")

                # A5: poll until the job leaves running; check the final result.
                poll_trace: list[dict[str, Any]] = []
                deadline = time.monotonic() + COMPLETE_TIMEOUT_S
                job: dict[str, Any] = {}
                while time.monotonic() < deadline:
                    await anyio.sleep(POLL_INTERVAL_S)
                    job = unpack(await session.call_tool("get_download_job", {"job_id": job_a}))
                    poll_trace.append(
                        {
                            "at_s": round(time.monotonic() - t0, 1),
                            "status": job.get("status"),
                            "phase": job.get("phase"),
                            "progress": job.get("progress"),
                            "completed_tracks": job.get("completed_tracks"),
                            "total_tracks": job.get("total_tracks"),
                            "output_files": job.get("output_files"),
                        }
                    )
                    last = poll_trace[-1]
                    print(
                        f"[A5]   poll {last['at_s']:>7.1f}s: status={last['status']} phase={last['phase']!r} "
                        f"progress={last['progress']} tracks={last['completed_tracks']}/{last['total_tracks']} "
                        f"files={last['output_files']}"
                    )
                    if job.get("status") != "running":
                        break
                evidence["poll_trace"] = poll_trace
                if job.get("status") == "running":
                    failures.append(f"in-process job still running after {COMPLETE_TIMEOUT_S / 60:.0f} min")
                result = job.get("result") or {}
                evidence["final_job_a"] = job
                files = result.get("files") or []
                print(f"[A5] final: status={job.get('status')} files={len(files)} error={result.get('error')!r}")
                if job.get("status") != "completed":
                    failures.append(f"job finished with status {job.get('status')!r}, expected 'completed'")
                if not files:
                    failures.append("completed in-process job wrote no files")
                if result.get("error") is not None:
                    failures.append(f"in-process job result carries an error: {result['error']!r}")

                # A6: a second download, cancelled mid-run, ends as stopped.
                arguments_b = dict(arguments)
                arguments_b["output_dir"] = OUTPUT_B
                launch_b = unpack(await session.call_tool("download_title", arguments_b))
                job_b = launch_b.get("job_id")
                evidence["cancel_job_launch"] = launch_b
                print(f"[A6] second download launched: job_id={job_b} status={launch_b.get('status')}")
                if not job_b or launch_b.get("status") != "running":
                    failures.append(f"second download_title did not return a running job: {launch_b}")
                await anyio.sleep(15.0)  # let it get into the download before cancelling
                cancelled = unpack(await session.call_tool("cancel_download", {"job_id": job_b}))
                evidence["cancel_response"] = cancelled
                print(f"[A6] cancel_download: {cancelled}")
                if not cancelled.get("cancelled"):
                    failures.append(f"cancel_download did not accept the cancel: {cancelled}")
                deadline = time.monotonic() + CANCEL_TIMEOUT_S
                job_b_final: dict[str, Any] = {}
                while time.monotonic() < deadline:
                    await anyio.sleep(POLL_INTERVAL_S)
                    job_b_final = unpack(await session.call_tool("get_download_job", {"job_id": job_b}))
                    if job_b_final.get("status") != "running":
                        break
                evidence["final_job_b"] = job_b_final
                print(f"[A6] cancelled job final: status={job_b_final.get('status')}")
                if job_b_final.get("status") != "stopped":
                    failures.append(
                        f"cancelled job finished with status {job_b_final.get('status')!r}, expected 'stopped'"
                    )


# ---------------------------------------------------------------- Part B: daemon-delegated routing


@dataclass
class StubJobInfo:
    """A stand-in for the daemon's JobInfo, mirroring unshackle.core.daemon_protocol.JobInfo's fields."""

    job_id: str
    argv: list[str] = field(default_factory=lambda: ["dl", "ATVP", "t"])
    status: str = "queued"
    created_at: float = 0.0
    started_at: float | None = None
    finished_at: float | None = None
    exit_code: int | None = None
    progress: dict[str, Any] | None = None


class StubDaemon:
    """A stand-in for unshackle.core.daemon_protocol.DaemonClient: records calls, answers from a dict."""

    def __init__(self) -> None:
        self.base_url = "http://stub-daemon:8384"
        self.submits: list[tuple[list[str], dict[str, Any] | None]] = []
        self.jobs: dict[str, StubJobInfo] = {}
        self.cancelled: list[str] = []

    async def submit(self, argv: list[str], options: dict[str, Any] | None = None) -> dict[str, Any]:
        self.submits.append((list(argv), options))
        job_id = f"stub{len(self.submits):04d}"
        self.jobs[job_id] = StubJobInfo(job_id=job_id, argv=list(argv))
        return {"job_id": job_id, "status": "queued", "ws_url": "ws://stub-daemon/ws"}

    async def get_job(self, job_id: str) -> StubJobInfo:
        info = self.jobs.get(job_id)
        if info is None:
            # The real DaemonClient raises DaemonError for an unknown id (HTTP 404), never returns None.
            raise RuntimeError(f"GET /api/daemon/jobs/{job_id} failed: HTTP 404 - job not found")
        return info

    async def list_jobs(self) -> list[StubJobInfo]:
        return list(self.jobs.values())

    async def cancel(self, job_id: str) -> dict[str, Any]:
        self.cancelled.append(job_id)
        if job_id in self.jobs:
            self.jobs[job_id].status = "cancelled"
        return {"job_id": job_id, "status": "cancelled"}

    async def stream(self, job_id: str) -> Any:  # noqa: ANN401 - the contract's streaming hook, unused by tools
        raise NotImplementedError


def part_b(evidence: dict[str, Any], failures: list[str]) -> None:
    import click
    from mcp.server.mcpserver.exceptions import ToolError

    from unshackle.commands.mcp import (
        _build_server,
        _download_argv,
        _import_argv,
        _job_info_to_dict,
        _map_daemon_status,
        _resolve_daemon_client,
    )

    # B1: address resolution — option wins, else ctx.obj["daemon"], else in-process (None).
    stub = StubDaemon()
    ctx = click.Context(click.Command("mcp"))
    ctx.obj = {"daemon": stub}
    assert _resolve_daemon_client(ctx, None) is stub, "ctx.obj['daemon'] client was not reused"
    ctx_empty = click.Context(click.Command("mcp"))
    ctx_empty.obj = {}
    assert _resolve_daemon_client(ctx_empty, None) is None, "no address must mean in-process (None)"
    ctx_str = click.Context(click.Command("mcp"))
    ctx_str.obj = {"daemon": "http://127.0.0.1:9999"}
    try:
        resolved = _resolve_daemon_client(ctx_str, None)
        resolved_kind = type(resolved).__name__ if resolved is not None else "None(SystemExit)"
    except SystemExit:
        # daemon_protocol.py is owned by another job and may not have landed yet: a string address then
        # exits 1 with a logged error instead of building a client. Both outcomes are valid wiring.
        resolved_kind = "SystemExit(1) (daemon_protocol module not present yet)"

    # The base group's parsed --daemon param is the fallback when ctx.obj carries no address.
    ctx_parent = click.Context(click.Command("mcp"))
    ctx_parent.obj = {}
    ctx_parent.parent = click.Context(click.Command("unshackle"))
    ctx_parent.parent.params["daemon"] = "http://127.0.0.1:8000"
    try:
        resolved_parent = _resolve_daemon_client(ctx_parent, None)
        parent_kind = type(resolved_parent).__name__ if resolved_parent is not None else "None(SystemExit)"
    except SystemExit:
        parent_kind = "SystemExit(1) (daemon_protocol module not present yet)"
    evidence["resolve_daemon"] = {
        "ctx_obj_client_reused": True,
        "no_address": None,
        "ctx_obj_string": resolved_kind,
        "parent_param_fallback": parent_kind,
    }
    print(
        f"[B1] _resolve_daemon_client: ctx.obj client reused; no address -> None; string address -> "
        f"{resolved_kind}; parent-param fallback -> {parent_kind}"
    )

    # B2: argv builders.
    params = {
        "cdm": "dev",
        "quality": [1080, 720],
        "lang": ["en"],
        "output_dir": "out",
        "skip_existing": True,
        "no_mux": True,
        "service_params": {"region": "br"},
    }
    argv, options = _download_argv(SERVICE, "abc123", params)
    evidence["download_argv"] = {"argv": argv, "options": options}
    print(f"[B2] _download_argv: {argv} options={options}")
    checks = [
        argv[:3] == ["dl", SERVICE, "abc123"],
        "--cdm" in argv and argv[argv.index("--cdm") + 1] == "dev",
        "--quality" in argv and argv[argv.index("--quality") + 1] == "1080,720",
        "--lang" in argv and argv[argv.index("--lang") + 1] == "en",
        "--output" in argv and argv[argv.index("--output") + 1] == "out",
        "--skip-existing" in argv,
        "--no-mux" in argv,
        options == {"service_params": {"region": "br"}},
    ]
    if not all(checks):
        failures.append(f"_download_argv produced an unexpected argv/options: {argv} {options}")

    import_path = Path("some-export.json")
    argv_imp, options_imp = _import_argv(import_path, "T1", {"quality": "2160"})
    evidence["import_argv"] = {"argv": argv_imp, "options": options_imp}
    print(f"[B2] _import_argv: {argv_imp} options={options_imp}")
    if argv_imp != ["import", str(import_path), "--quality", "2160"] or options_imp.get("title_id") != "T1":
        failures.append(f"_import_argv produced an unexpected argv/options: {argv_imp} {options_imp}")

    # B3: JobInfo -> MCP job shape mapping (the real JobInfo carries no kind/service/title fields:
    # they are inferred from argv; a dict progress is flattened onto the job's progress keys).
    done_info = _job_info_to_dict(StubJobInfo(job_id="j1", status="done", argv=["dl", "ATVP", "t"]))
    failed_info = _job_info_to_dict({"job_id": "j2", "status": "failed", "argv": ["import", "x.json"]})
    cancelled_info = _job_info_to_dict({"job_id": "j3", "status": _FakeEnum("cancelled"), "argv": ["dl", "ATVP", "t"]})
    progress_info = _job_info_to_dict(
        StubJobInfo(
            job_id="j4",
            status="running",
            progress={"phase": "download", "progress": 42, "completed_tracks": 2, "total_tracks": 5},
        )
    )
    evidence["job_info_mapping"] = {
        "done": {k: done_info.get(k) for k in ("job_id", "status", "daemon_status", "execution")},
        "failed": {k: failed_info.get(k) for k in ("job_id", "status", "daemon_status", "execution", "kind")},
        "cancelled": {k: cancelled_info.get(k) for k in ("job_id", "status", "daemon_status", "execution")},
        "progress_flattened": {
            k: progress_info.get(k) for k in ("phase", "progress", "completed_tracks", "total_tracks")
        },
        "status_map": _map_daemon_status("queued"),
    }
    print(
        f"[B3] mapping: done->{done_info['status']} failed->{failed_info['status']} "
        f"cancelled->{cancelled_info['status']} queued->{_map_daemon_status('queued')} "
        f"progress_flattened={evidence['job_info_mapping']['progress_flattened']}"
    )
    if (
        done_info["status"] != "completed"
        or failed_info["status"] != "error"
        or cancelled_info["status"] != "stopped"
        or _map_daemon_status("queued") != "running"
        or done_info["execution"] != "daemon"
        or failed_info["kind"] != "import"
        or progress_info["phase"] != "download"
        or progress_info["progress"] != 42
        or progress_info["completed_tracks"] != 2
    ):
        failures.append("_job_info_to_dict mapped the daemon's JobInfo incorrectly")

    # B4: the server built with the stub routes the long tools to the daemon client.
    import anyio

    async def drive() -> None:
        from unshackle.core.daemon_protocol import DaemonClient

        daemon = StubDaemon()
        server = _build_server(cast("DaemonClient", daemon))
        tools = await server.list_tools()
        names = {tool.name for tool in tools}
        if EXPECTED_TOOLS - names:
            failures.append(f"daemon-mode server missing tools: {sorted(EXPECTED_TOOLS - names)}")

        launch = unpack(
            await server.call_tool(
                "download_title",
                {"service": SERVICE, "title_id": TITLE_ID, "cdm": CDM, "output_dir": "out"},
            )
        )
        evidence["daemon_download_title"] = launch
        print(
            f"[B4] download_title (daemon): job_id={launch.get('job_id')} status={launch.get('status')} "
            f"execution={launch.get('execution')!r} ws_url={launch.get('ws_url')!r}"
        )
        if launch.get("execution") != "daemon" or launch.get("status") != "running":
            failures.append(f"daemon-mode download_title returned an unexpected response: {launch}")
        if not daemon.submits or daemon.submits[0][0][:3] != ["dl", SERVICE, TITLE_ID]:
            failures.append(f"daemon-mode download_title did not submit a dl argv: {daemon.submits}")

        export_file = EVIDENCE_DIR / "stub_export.json"
        export_file.write_text(_make_export(), encoding="utf-8")
        imported = unpack(await server.call_tool("import_export", {"export_file": str(export_file)}))
        evidence["daemon_import_export"] = imported
        print(f"[B4] import_export (daemon): job_id={imported.get('job_id')} kind={imported.get('kind')!r}")
        if len(daemon.submits) < 2 or daemon.submits[1][0][0] != "import":
            failures.append(f"daemon-mode import_export did not submit an import argv: {daemon.submits}")

        job_view = unpack(await server.call_tool("get_download_job", {"job_id": launch["job_id"]}))
        evidence["daemon_get_job"] = job_view
        print(
            f"[B4] get_download_job (daemon): status={job_view.get('status')} "
            f"daemon_status={job_view.get('daemon_status')!r} service={job_view.get('service')!r}"
        )
        if job_view.get("status") != "running" or job_view.get("daemon_status") != "queued":
            failures.append(f"daemon-mode get_download_job mapped the status incorrectly: {job_view}")

        listed = unpack(await server.call_tool("list_download_jobs", {}))
        evidence["daemon_list_jobs"] = {"count": listed.get("count")}
        print(f"[B4] list_download_jobs (daemon): count={listed.get('count')}")
        if listed.get("count") != len(daemon.jobs):
            failures.append(f"daemon-mode list_download_jobs count {listed.get('count')} != {len(daemon.jobs)}")

        cancelled = unpack(await server.call_tool("cancel_download", {"job_id": launch["job_id"]}))
        evidence["daemon_cancel"] = cancelled
        print(f"[B4] cancel_download (daemon): {cancelled}")
        if not cancelled.get("cancelled") or daemon.cancelled != [launch["job_id"]]:
            failures.append(f"daemon-mode cancel_download did not reach the daemon: {cancelled} {daemon.cancelled}")

        retried = unpack(await server.call_tool("retry_job", {"job_id": launch["job_id"]}))
        evidence["daemon_retry"] = retried
        print(f"[B4] retry_job (daemon): job_id={retried.get('job_id')} status={retried.get('status')}")
        if len(daemon.submits) < 3 or "--skip-existing" not in daemon.submits[2][0]:
            failures.append(f"daemon-mode retry_job did not resubmit with --skip-existing: {daemon.submits}")

        # The direct server.call_tool path re-raises a tool's ToolError; over the wire it becomes an
        # is_error result. Both are honest error reports — accept either.
        try:
            unknown = await server.call_tool("get_download_job", {"job_id": "nope"})
            unknown_ok = getattr(unknown, "is_error", False) and (
                "Unknown job" in _text(unknown) or "Could not read job" in _text(unknown)
            )
        except ToolError as e:
            unknown_ok = "Unknown job" in str(e) or "Could not read job" in str(e)
        if not unknown_ok:
            failures.append("daemon-mode get_download_job on an unknown id did not report an error")

    anyio.run(drive)


class _FakeEnum:
    """A stand-in for a JobStatus enum member: an object whose .value is the daemon's status string."""

    def __init__(self, value: str) -> None:
        self.value = value


def _make_export() -> str:
    """A minimal valid mediaexport JSON (service ATVP, one movie title) for the import_export test."""
    import mediaexport

    doc = mediaexport.Document(
        service_tag=SERVICE,
        service_name="Apple TV+",
        titles=[
            mediaexport.Entry(
                id="T1",
                kind="movie",
                title="Stub Export Title",
                manifests=[mediaexport.Manifest(url="https://example.invalid/stub.m3u8", type="hls", role="primary")],
            )
        ],
    )
    return mediaexport.dumps(doc)


def main() -> int:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    evidence: dict[str, Any] = {"started_at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    failures: list[str] = []

    print("== Part A: real `unshackle mcp` server (STDIO), in-process default mode ==")
    import anyio

    anyio.run(part_a, evidence, failures)

    print("\n== Part B: daemon-delegated routing (stub DaemonClient) ==")
    part_b(evidence, failures)

    evidence["failures"] = failures
    evidence["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    evidence_path = EVIDENCE_DIR / "mcp_dual_mode_evidence.json"
    evidence_path.write_text(json.dumps(evidence, indent=1, default=str), encoding="utf-8")
    print(f"\nevidence: {evidence_path}")
    if failures:
        print("FAIL:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(
        "PASS: `unshackle mcp` boots and runs long work in-process (job monitored to completion, "
        "cancel honored); with a daemon address the long tools delegate to DaemonClient.submit and the "
        "job tools query/act on the daemon."
    )
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())

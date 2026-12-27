"""Verify the four new MCP tools end to end against the real `unshackle mcp` server.

Drives the server over its STDIO JSON-RPC wire with the MCP SDK's own client, mirroring
verify_mcp_async_jobs.py:

1. ``list_cdms`` — a device placed in a *subfolder* of the wvds folder must appear (recursive scan),
   with its DRM system and capabilities;
2. ``parse_cdm`` — real .wvd and .prd files parse to their real capabilities; a missing file and a
   wrong extension both raise ToolError;
3. ``list_tracks`` — an ATVP title returns per-title video/audio/subtitle ladders with counts, the
   response stays inside the 16 MiB MCP message frame; the explicit ``cdm`` path works and an unknown
   CDM raises ToolError;
4. ``reload_services`` — a trivial edit to a service's ``__init__.py`` re-imports cleanly (targeted and
   all-services paths), with no load errors;
5. ``clear_cache`` — the cache directory is emptied and the freed bytes reported;
6. ``retry_job`` — an unknown job raises ToolError; a real download is retried and the new job starts
   running with ``skip_existing`` on, then is polled to its final status.

Run from the unshackle package directory: ``uv run python verify_mcp_new_tools.py``.
Evidence is written to ``%TEMP%\\opencode\\mcp_new_tools_evidence.json``; server logs go to the sibling
stderr log.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any

SERVICE = "ATVP"
TITLE_ID = "umc.cmc.12l86ri6vfjlimw2m8b8dzszs"  # Snoopy in Space: The Search for Life (2019)
CDM = "mtc_mtc_atv_atv_sl3000_68de0d4e"  # PlayReady SL3000, proven against Apple's fpsRequest
OUTPUT_DIR = "downloads/mcp_new_tools"
SUBFOLDER_NAME = "mcp_verify_subfolder"
PROBE_DEVICE = "ladder_probe"
RELOAD_PROBE_SERVICE = "PRMT"
MESSAGE_FRAME_LIMIT = 16 * 1024 * 1024  # the MCP stdio client's per-message stdout limit
POLL_INTERVAL_S = 5.0
JOB_TIMEOUT_S = 15 * 60.0

HERE = Path(__file__).resolve().parent
EVIDENCE_DIR = Path(os.environ.get("TEMP", ".")) / "opencode"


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


async def expect_tool_error(session: Any, tool: str, arguments: dict[str, Any]) -> str:
    """Call a tool expected to raise ToolError; return its error text, or raise on an unexpected success."""
    result = await session.call_tool(tool, arguments)
    if not getattr(result, "is_error", False):
        raise RuntimeError(f"{tool} did not raise ToolError; it returned {_text(result)[:200]!r}")
    return _text(result)


async def poll_job(session: Any, job_id: str, label: str, evidence: dict[str, Any]) -> dict[str, Any]:
    """Poll get_download_job until the job leaves 'running'; record the final state."""
    import anyio

    deadline = time.monotonic() + JOB_TIMEOUT_S
    job: dict[str, Any] = {}
    while time.monotonic() < deadline:
        await anyio.sleep(POLL_INTERVAL_S)
        job = unpack(await session.call_tool("get_download_job", {"job_id": job_id}))
        print(
            f"  {label} {job_id}: status={job.get('status')} phase={job.get('phase')!r} "
            f"progress={job.get('progress')} tracks={job.get('completed_tracks')}/{job.get('total_tracks')}"
        )
        if job.get("status") != "running":
            break
    evidence[f"{label}_final"] = job
    return job


async def main() -> int:
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    evidence: dict[str, Any] = {
        "service": SERVICE,
        "title_id": TITLE_ID,
        "cdm": CDM,
        "output_dir": OUTPUT_DIR,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    failures: list[str] = []

    from unshackle.core.config import config

    stderr_log = EVIDENCE_DIR / "mcp_new_tools_stderr.log"
    server = StdioServerParameters(
        command="uv",
        args=["run", "unshackle", "mcp"],
        cwd=str(HERE),
    )
    with open(stderr_log, "w", encoding="utf-8", errors="replace") as errlog:
        async with stdio_client(server, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as session:
                init = await session.initialize()
                evidence["initialize"] = {
                    "server": init.server_info.model_dump() if init.server_info else None,
                    "protocol_version": init.protocol_version,
                }
                print(f"initialize: server={evidence['initialize']['server']} protocol={init.protocol_version}")

                # --- 1. list_cdms: recursive folder scan + capabilities -------------------------------
                wvds = Path(config.directories.wvds)
                subfolder = wvds / SUBFOLDER_NAME
                probe_file = subfolder / f"{PROBE_DEVICE}.wvd"
                created_dir = not subfolder.exists()
                subfolder.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(wvds / "device.wvd", probe_file)
                try:
                    cdms = unpack(await session.call_tool("list_cdms", {}))
                    evidence["list_cdms"] = {
                        "count": cdms.get("count"),
                        "probe_seen": any(c.get("name") == PROBE_DEVICE for c in cdms.get("cdms", [])),
                        "probe_entry": next((c for c in cdms.get("cdms", []) if c.get("name") == PROBE_DEVICE), None),
                        "sample": cdms.get("cdms", [])[:3],
                    }
                    print(f"list_cdms: {cdms.get('count')} devices; subfolder probe '{PROBE_DEVICE}' seen")
                    probe = evidence["list_cdms"]["probe_entry"]
                    if not evidence["list_cdms"]["probe_seen"]:
                        failures.append(
                            f"list_cdms did not find the subfolder device '{PROBE_DEVICE}' (recursive scan)"
                        )
                    elif not (probe.get("system") and probe.get("security_level") and probe.get("device_model")):
                        failures.append(f"subfolder device entry lacks capabilities: {probe}")
                finally:
                    probe_file.unlink(missing_ok=True)
                    if created_dir:
                        subfolder.rmdir()

                # --- 2. parse_cdm: real files + error paths -------------------------------------------
                wvd_path = wvds / "nintendo_switch_oled_16.0.1@001_cebb2661_8158_l3.wvd"
                prd_path = Path(config.directories.prds) / "mtc_mtc_atv_atv_sl3000_68de0d4e.prd"
                parsed_wvd = unpack(await session.call_tool("parse_cdm", {"path": str(wvd_path)}))
                parsed_prd = unpack(await session.call_tool("parse_cdm", {"path": str(prd_path)}))
                evidence["parse_cdm"] = {"widevine": parsed_wvd, "playready": parsed_prd}
                print(
                    f"parse_cdm wvd: {parsed_wvd.get('system')} {parsed_wvd.get('security_level')} {parsed_wvd.get('device_model')!r}"
                )
                print(
                    f"parse_cdm prd: {parsed_prd.get('system')} {parsed_prd.get('security_level')} {parsed_prd.get('device_model')!r}"
                )
                if (parsed_wvd.get("security_level"), parsed_wvd.get("system_id")) != ("L3", "8158"):
                    failures.append(f"parse_cdm .wvd wrong capabilities: {parsed_wvd}")
                if parsed_prd.get("security_level") != "SL3000":
                    failures.append(f"parse_cdm .prd wrong security level: {parsed_prd}")
                missing = await expect_tool_error(session, "parse_cdm", {"path": str(wvds / "no_such_device_xyz.wvd")})
                (EVIDENCE_DIR / "cdm_extension_probe.txt").write_text("not a device", encoding="utf-8")
                wrong_ext = await expect_tool_error(
                    session, "parse_cdm", {"path": str(EVIDENCE_DIR / "cdm_extension_probe.txt")}
                )
                evidence["parse_cdm_errors"] = {"missing": missing, "wrong_extension": wrong_ext}
                print(f"parse_cdm errors: missing -> {missing[:80]!r}; wrong extension -> {wrong_ext[:80]!r}")

                # --- 3. list_tracks: ladders, frame size, cdm paths ----------------------------------
                t0 = time.monotonic()
                tracks = unpack(await session.call_tool("list_tracks", {"service": SERVICE, "title_id": TITLE_ID}))
                tracks_seconds = time.monotonic() - t0
                payload_bytes = len(json.dumps(tracks, default=str).encode("utf-8"))
                evidence["list_tracks"] = {
                    "seconds": round(tracks_seconds, 1),
                    "payload_bytes": payload_bytes,
                    "count": tracks.get("count"),
                    "first_title": tracks.get("titles", [{}])[0] if tracks.get("titles") else None,
                }
                print(
                    f"list_tracks: {tracks.get('count')} titles in {tracks_seconds:.1f}s, "
                    f"payload {payload_bytes} bytes ({payload_bytes / MESSAGE_FRAME_LIMIT:.0%} of the 16 MiB frame)"
                )
                if payload_bytes >= MESSAGE_FRAME_LIMIT:
                    failures.append(f"list_tracks payload {payload_bytes} bytes exceeds the 16 MiB MCP message frame")
                if not tracks.get("titles"):
                    failures.append("list_tracks returned no titles")
                else:
                    first = tracks["titles"][0].get("tracks", {})
                    if not ({"video", "audio", "subtitles", "counts"} <= set(first)):
                        failures.append(f"list_tracks title lacks the ladder keys: {sorted(first)}")
                    elif not (first["video"] and first["audio"] and first["subtitles"]):
                        failures.append(f"list_tracks first title has an empty ladder: {first['counts']}")
                with_cdm = unpack(
                    await session.call_tool("list_tracks", {"service": SERVICE, "title_id": TITLE_ID, "cdm": CDM})
                )
                evidence["list_tracks_with_cdm"] = {
                    "count": with_cdm.get("count"),
                    "first_video_rungs": (with_cdm.get("titles") or [{}])[0].get("tracks", {}).get("video"),
                }
                print(f"list_tracks cdm={CDM}: {with_cdm.get('count')} titles")
                if with_cdm.get("count") != tracks.get("count"):
                    failures.append(
                        f"list_tracks with cdm returned {with_cdm.get('count')} titles, expected {tracks.get('count')}"
                    )
                bad_cdm = await expect_tool_error(
                    session, "list_tracks", {"service": SERVICE, "title_id": TITLE_ID, "cdm": "no_such_device_xyz"}
                )
                evidence["list_tracks_unknown_cdm"] = bad_cdm
                print(f"list_tracks unknown cdm -> {bad_cdm[:80]!r}")

                # --- 4. reload_services: trivial edit re-imports cleanly ------------------------------
                from unshackle.core.services import Services

                probe_tag = Services.get_tag(RELOAD_PROBE_SERVICE)
                service_file = Services.get_path(probe_tag) / "__init__.py"
                original = service_file.read_text(encoding="utf-8")
                try:
                    service_file.write_text(original + "\n# mcp verify: trivial reload probe\n", encoding="utf-8")
                    reloaded_one = unpack(await session.call_tool("reload_services", {"tags": [probe_tag]}))
                    print(
                        f"reload_services([{probe_tag}]): reloaded={reloaded_one.get('reloaded')} errors={reloaded_one.get('load_errors')}"
                    )
                    if probe_tag not in reloaded_one.get("reloaded", []):
                        failures.append(f"reload_services did not reload '{probe_tag}' after the edit")
                    if reloaded_one.get("load_errors"):
                        failures.append(f"reload_services reported load errors: {reloaded_one['load_errors']}")
                    reloaded_all = unpack(await session.call_tool("reload_services", {}))
                    evidence["reload_services"] = {
                        "targeted": reloaded_one,
                        "all": {
                            "requested": reloaded_all.get("requested"),
                            "load_errors": reloaded_all.get("load_errors"),
                        },
                    }
                    print(
                        f"reload_services(): {len(reloaded_all.get('requested', []))} tags, errors={reloaded_all.get('load_errors')}"
                    )
                    if reloaded_all.get("load_errors"):
                        failures.append(f"reload_services() reported load errors: {reloaded_all['load_errors']}")
                finally:
                    service_file.write_text(original, encoding="utf-8")
                    await session.call_tool(
                        "reload_services", {"tags": [probe_tag]}
                    )  # leave the server on the restored file

                # --- 5. clear_cache ------------------------------------------------------------------
                cleared = unpack(await session.call_tool("clear_cache", {}))
                evidence["clear_cache"] = cleared
                print(
                    f"clear_cache: dir={cleared.get('cache_dir')} files_removed={cleared.get('files_removed')} "
                    f"freed={cleared.get('freed_bytes')} bytes"
                )
                if not cleared.get("cleared"):
                    failures.append("clear_cache did not report cleared=True")

                # --- 6. retry_job: error path, then a real download -> retry -------------------------
                unknown = await expect_tool_error(session, "retry_job", {"job_id": "does_not_exist_123"})
                evidence["retry_job_unknown"] = unknown
                print(f"retry_job unknown -> {unknown[:80]!r}")

                launch = unpack(
                    await session.call_tool(
                        "download_title",
                        {
                            "service": SERVICE,
                            "title_id": TITLE_ID,
                            "cdm": CDM,
                            "output_dir": OUTPUT_DIR,
                            "options": {"wanted": "S01E01", "a_lang": ["en"], "s_lang": ["en"], "quality": 720},
                        },
                    )
                )
                job_id = launch.get("job_id")
                evidence["retry_source_job"] = {"job_id": job_id, "status": launch.get("status")}
                print(f"download_title: job_id={job_id} status={launch.get('status')}")
                if not job_id:
                    failures.append("download_title returned no job_id to retry")
                else:
                    source = await poll_job(session, job_id, "source", evidence)
                    print(f"source job final: status={source.get('status')}")
                    retry = unpack(await session.call_tool("retry_job", {"job_id": job_id}))
                    evidence["retry_job"] = {k: retry.get(k) for k in ("job_id", "status", "message")}
                    retry_id = retry.get("job_id")
                    print(f"retry_job: new job_id={retry_id} status={retry.get('status')}")
                    if not retry_id or retry_id == job_id:
                        failures.append(f"retry_job did not start a new job (got {retry_id!r} for {job_id!r})")
                    if retry.get("status") != "running":
                        failures.append(f"retry_job status is {retry.get('status')!r}, expected 'running'")
                    if "skip_existing" not in (retry.get("message") or "").lower():
                        failures.append("retry_job message does not mention skip_existing")
                    if retry_id:
                        retried = unpack(await session.call_tool("get_download_job", {"job_id": retry_id}))
                        params = retried.get("params") or {}
                        evidence["retry_job_params"] = params
                        print(f"retry job params: skip_existing={params.get('skip_existing')!r}")
                        if params.get("skip_existing") is not True:
                            failures.append(f"retry job params lack skip_existing=True: {params}")
                        final = await poll_job(session, retry_id, "retry", evidence)
                        print(f"retry job final: status={final.get('status')}")
                        if final.get("status") == "running":
                            cancelled = unpack(await session.call_tool("cancel_download", {"job_id": retry_id}))
                            evidence["retry_cancelled"] = cancelled
                            print(f"retry still running after {JOB_TIMEOUT_S / 60:.0f} min; cancelled: {cancelled}")

    evidence["failures"] = failures
    evidence["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    evidence_path = EVIDENCE_DIR / "mcp_new_tools_evidence.json"
    evidence_path.write_text(json.dumps(evidence, indent=1, default=str), encoding="utf-8")
    print(f"\nevidence: {evidence_path}")
    if failures:
        print("FAIL:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(
        "PASS: list_cdms scans subfolders with capabilities; parse_cdm parses real .wvd/.prd; "
        "list_tracks returns ladders inside the 16 MiB frame (cdm + error paths too); reload_services "
        "re-imports after a trivial edit; clear_cache empties the cache; retry_job re-runs a finished "
        "download as a new skip_existing job."
    )
    return 0


if __name__ == "__main__":
    import anyio

    sys.exit(anyio.run(main))

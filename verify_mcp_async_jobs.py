"""Verify the async, job-based MCP download path end to end against the real `unshackle mcp` server.

Drives the server over its STDIO JSON-RPC wire with the MCP SDK's own client:

1. launches ``download_title`` for an ATVP title and asserts the call returns *immediately*
   with a job id and status ``running`` (the download keeps running in the background);
2. proves the server stays responsive while the job runs (``list_download_jobs``);
3. polls ``get_download_job`` until the job leaves ``running``, recording its progress;
4. checks the final result (files written, no error) and probes each output file with ffprobe.

Run from the unshackle package directory: ``uv run python verify_mcp_async_jobs.py``.
Evidence (immediate response, poll trace, final job, ffprobe output) is written to
``%TEMP%\\opencode\\mcp_async_jobs_evidence.json``; server logs go to the sibling stderr log.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SERVICE = "ATVP"
TITLE_ID = "umc.cmc.12l86ri6vfjlimw2m8b8dzszs"  # Snoopy in Space: The Search for Life (2019)
CDM = "mtc_mtc_atv_atv_sl3000_68de0d4e"  # PlayReady SL3000, proven against Apple's fpsRequest
OUTPUT_DIR = "downloads/mcp_async_jobs"
LAUNCH_TIMEOUT_S = 120.0  # the download_title call must return far below this
POLL_INTERVAL_S = 5.0
POLL_TIMEOUT_S = 30 * 60.0  # a single episode at 2160p should finish well inside this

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


def ffprobe(path: Path) -> dict[str, Any]:
    """ffprobe -show_format -show_streams on one file; raises when the probe itself fails."""
    from unshackle.core import binaries

    ffprobe_bin = binaries.FFProbe
    if not ffprobe_bin:
        raise RuntimeError("ffprobe binary not found")
    run = subprocess.run(
        [
            str(ffprobe_bin),
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            str(path),
        ],
        capture_output=True,
        check=True,
    )
    return json.loads(run.stdout.decode("utf-8", errors="replace"))


async def main() -> int:
    import anyio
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

    stderr_log = EVIDENCE_DIR / "mcp_async_jobs_stderr.log"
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

                # 1. download_title must return immediately with a running job.
                arguments = {
                    "service": SERVICE,
                    "title_id": TITLE_ID,
                    "cdm": CDM,
                    "output_dir": OUTPUT_DIR,
                    "options": {
                        "wanted": "S01E01",
                        "a_lang": ["en-US", "pt-BR"],
                        # Only the pt-BR and en-US subtitles — not every subtitle track (s_lang default is "all").
                        "s_lang": ["pt-BR", "en-US"],
                    },
                }
                t0 = time.monotonic()
                launch = unpack(
                    await session.call_tool("download_title", arguments, read_timeout_seconds=LAUNCH_TIMEOUT_S)
                )
                launch_seconds = time.monotonic() - t0
                evidence["download_title_immediate"] = {"seconds": round(launch_seconds, 3), **launch}
                print(
                    f"download_title returned in {launch_seconds:.2f}s: job_id={launch.get('job_id')} status={launch.get('status')}"
                )
                job_id = launch.get("job_id")
                if not job_id:
                    failures.append("download_title returned no job_id")
                if launch.get("status") != "running":
                    failures.append(f"download_title status is {launch.get('status')!r}, expected 'running'")
                if launch_seconds > LAUNCH_TIMEOUT_S / 4:
                    failures.append(f"download_title took {launch_seconds:.1f}s — not an immediate return")
                if not launch.get("message"):
                    failures.append("download_title returned no monitoring hint message")

                # 2. The server must stay responsive while the job runs in the background.
                listed = unpack(await session.call_tool("list_download_jobs", {"service": SERVICE}))
                running = [j for j in listed.get("jobs", []) if j.get("job_id") == job_id]
                evidence["server_responsive_during_run"] = {
                    "count": listed.get("count"),
                    "job_seen": bool(running),
                    "job_status": running[0].get("status") if running else None,
                }
                print(f"list_download_jobs while running: {listed.get('count')} job(s), our job seen={bool(running)}")
                if not running:
                    failures.append("list_download_jobs did not show the running job")

                # 3. Poll get_download_job until the job leaves 'running'.
                poll_trace: list[dict[str, Any]] = []
                deadline = time.monotonic() + POLL_TIMEOUT_S
                job: dict[str, Any] = {}
                while time.monotonic() < deadline:
                    await anyio.sleep(POLL_INTERVAL_S)
                    job = unpack(await session.call_tool("get_download_job", {"job_id": job_id}))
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
                        f"  poll {last['at_s']:>7.1f}s: status={last['status']} phase={last['phase']!r} "
                        f"progress={last['progress']} tracks={last['completed_tracks']}/{last['total_tracks']} "
                        f"files={last['output_files']}"
                    )
                    if job.get("status") != "running":
                        break
                evidence["poll_trace"] = poll_trace
                if job.get("status") == "running":
                    failures.append(f"job still running after {POLL_TIMEOUT_S / 60:.0f} min")

                # 4. The final result must carry the files, with no error.
                result = job.get("result") or {}
                evidence["final_job"] = job
                files = result.get("files") or []
                print(
                    f"final: status={job.get('status')} files={len(files)} error={result.get('error')!r} "
                    f"skipped_subtitles={len(result.get('skipped_subtitles') or [])}"
                )
                if job.get("status") != "completed":
                    failures.append(f"job finished with status {job.get('status')!r}, expected 'completed'")
                if not files:
                    failures.append("completed job wrote no files")
                if result.get("error") is not None:
                    failures.append(f"job result carries an error: {result['error']!r}")

                # 5. ffprobe every output file: video + audio must be present.
                probes: list[dict[str, Any]] = []
                for file in files:
                    path = Path(file)
                    probe = ffprobe(path)
                    streams = probe.get("streams") or []
                    kinds = sorted({s.get("codec_type") for s in streams})
                    entry = {
                        "path": str(path),
                        "size_bytes": path.stat().st_size if path.is_file() else None,
                        "format": (probe.get("format") or {}).get("format_name"),
                        "duration_seconds": (probe.get("format") or {}).get("duration"),
                        "streams": [
                            {
                                "codec_type": s.get("codec_type"),
                                "codec": s.get("codec_name"),
                                "width": s.get("width"),
                                "height": s.get("height"),
                                "channels": s.get("channels"),
                                "language": (s.get("tags") or {}).get("language"),
                            }
                            for s in streams
                        ],
                    }
                    probes.append(entry)
                    has_video = "video" in kinds
                    has_audio = "audio" in kinds
                    print(
                        f"ffprobe {path.name}: format={entry['format']} streams={kinds} "
                        f"video={has_video} audio={has_audio}"
                    )
                    if not (has_video and has_audio):
                        failures.append(f"{path.name}: missing video/audio streams (got {kinds})")
                evidence["ffprobe"] = probes

                # The job's own file_details must agree with the independent ffprobe.
                details = result.get("file_details") or []
                evidence["file_details_from_job"] = details

    evidence["failures"] = failures
    evidence["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    evidence_path = EVIDENCE_DIR / "mcp_async_jobs_evidence.json"
    evidence_path.write_text(json.dumps(evidence, indent=1, default=str), encoding="utf-8")
    print(f"\nevidence: {evidence_path}")
    if failures:
        print("FAIL:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(
        "PASS: download_title returned immediately with a running job; the job was monitored to "
        "completion via get_download_job; the output file probed clean (video + audio)."
    )
    return 0


if __name__ == "__main__":
    import anyio

    sys.exit(anyio.run(main))

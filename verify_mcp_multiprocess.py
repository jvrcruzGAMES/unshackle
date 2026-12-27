"""Verify the re-architected MCP server downloads in SEPARATE worker processes, concurrently,
with durable state that survives an MCP restart.

Drives the real `unshackle mcp` server over its STDIO JSON-RPC wire with the MCP SDK client:

1. launches TWO ``download_title`` jobs and asserts each returns *immediately* with a job id and
   status ``running`` (the download keeps running in a separate process, not in the server);
2. proves the two jobs run in TWO SEPARATE worker processes (distinct ``worker_pid``s, both alive,
   neither is the server);
3. polls ``get_download_job`` for both while running, recording live progress from each worker;
4. RESTARTS the server mid-flight (closes server A, opens server B) and asserts both jobs are read
   back from the durable on-disk store by the new server, with their in-flight progress intact and
   the worker processes still alive — i.e. an MCP restart loses no progress;
5. cancels one of the two jobs under the restarted server and checks it reports ``stopped`` with the
   durable cancel flag set while the other keeps running;
6. waits for both to leave ``running`` and checks the final results (the uncancelled job completed
   with files and no error; the cancelled one stopped).

Run from the unshackle package directory: ``uv run python verify_mcp_multiprocess.py``.
Evidence is written to ``%TEMP%\\opencode\\mcp_multiprocess_evidence.json``; server logs go to the
sibling stderr logs.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

SERVICE = "ATVP"
TITLE_ID = "umc.cmc.12l86ri6vfjlimw2m8b8dzszs"  # Snoopy in Space: The Search for Life (2019)
CDM = "mtc_mtc_atv_atv_sl3000_68de0d4e"  # PlayReady SL3000, proven against Apple's fpsRequest
LAUNCH_TIMEOUT_S = 120.0
POLL_INTERVAL_S = 4.0
RESTART_AFTER_S = 18.0  # restart the server this long after launch, while both jobs are in flight
POLL_TIMEOUT_S = 25 * 60.0  # generous: two concurrent downloads plus a restart

HERE = Path(__file__).resolve().parent
EVIDENCE_DIR = Path(os.environ.get("TEMP", ".")) / "opencode"

# Two distinct concurrent jobs: same proven title, different output dir and quality, so each is its
# own download with its own worker process.
JOBS = [
    {"label": "job1", "output_dir": "downloads/mcp_mp_job1", "quality": 1080},
    {"label": "job2", "output_dir": "downloads/mcp_mp_job2", "quality": 720},
]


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


def read_store_jobs() -> list[dict[str, Any]]:
    """Read the durable job store directly off disk (independent of any server), for cross-checks."""
    from unshackle.commands.mcp_worker import job_store_dir

    store = job_store_dir()
    jobs: list[dict[str, Any]] = []
    if store.exists():
        for path in sorted(store.glob("*.json")):
            try:
                jobs.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, json.JSONDecodeError):
                continue
    return jobs


async def main() -> int:
    import anyio
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client

    from unshackle.commands.mcp_worker import process_alive

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    evidence: dict[str, Any] = {
        "service": SERVICE,
        "title_id": TITLE_ID,
        "cdm": CDM,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    failures: list[str] = []
    server_params = StdioServerParameters(command="uv", args=["run", "unshackle", "mcp"], cwd=str(HERE))

    job_ids: dict[str, str] = {}
    # Spawn-time pid hint from the launch response (on Windows the venv python.exe is a launcher, so
    # this may be the launcher's pid rather than the worker's). The authoritative worker pid is the
    # one the worker reports itself (os.getpid()) via get_download_job, captured in reported_pids.
    worker_pids: dict[str, int | None] = {}
    reported_pids: dict[str, int | None] = {}

    # ---- Server A: launch the two concurrent downloads and watch them start ----
    err_a = EVIDENCE_DIR / "mcp_multiprocess_serverA_stderr.log"
    with open(err_a, "w", encoding="utf-8", errors="replace") as errlog:
        async with stdio_client(server_params, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as session:
                init = await session.initialize()
                evidence["initialize"] = {
                    "server": init.server_info.model_dump() if init.server_info else None,
                    "protocol_version": init.protocol_version,
                }
                print(f"server A initialize: {evidence['initialize']['server']}")

                t0 = time.monotonic()
                for job in JOBS:
                    arguments = {
                        "service": SERVICE,
                        "title_id": TITLE_ID,
                        "cdm": CDM,
                        "output_dir": job["output_dir"],
                        "quality": job["quality"],
                        "options": {
                            "wanted": "S01E01",
                            "a_lang": ["en-US"],
                            "s_lang": ["en-US"],
                        },
                    }
                    launch_t = time.monotonic()
                    launched = unpack(
                        await session.call_tool("download_title", arguments, read_timeout_seconds=LAUNCH_TIMEOUT_S)
                    )
                    seconds = time.monotonic() - launch_t
                    evidence[f"launch_{job['label']}"] = {"seconds": round(seconds, 3), **launched}
                    jid = launched.get("job_id")
                    job_ids[job["label"]] = jid
                    print(
                        f"download_title[{job['label']}] returned in {seconds:.2f}s: "
                        f"job_id={jid} status={launched.get('status')} worker_pid={launched.get('worker_pid')}"
                    )
                    if not jid:
                        failures.append(f"{job['label']}: download_title returned no job_id")
                    if launched.get("status") != "running":
                        failures.append(f"{job['label']}: status is {launched.get('status')!r}, expected 'running'")
                    if seconds > LAUNCH_TIMEOUT_S / 4:
                        failures.append(f"{job['label']}: download_title took {seconds:.1f}s — not immediate")
                    worker_pids[job["label"]] = launched.get("worker_pid")

                # Both launches must be distinct jobs returning immediately. (The authoritative
                # "two separate worker processes" check runs during polling, from the pids the workers
                # report themselves — on Windows the venv python.exe is a launcher, so the launch
                # response's worker_pid can be the launcher's rather than the download process's.)
                distinct = len({jid for jid in job_ids.values() if jid}) == len(JOBS)
                evidence["launch_worker_pid_hints"] = {label: worker_pids[label] for label in job_ids}
                print(f"launch: job_ids distinct={distinct}, spawn pid hints={[worker_pids[label] for label in job_ids]}")
                if not distinct:
                    failures.append("the two download_title calls did not produce two distinct job ids")
                if not all(worker_pids.values()):
                    failures.append("a download_title call reported no worker pid")

                # Poll both jobs while running; record live progress from each worker, then restart.
                poll_trace: list[dict[str, Any]] = []
                restarted = False
                reported_workers_checked = False
                deadline = time.monotonic() + POLL_TIMEOUT_S
                while time.monotonic() < deadline:
                    await anyio.sleep(POLL_INTERVAL_S)
                    elapsed = time.monotonic() - t0
                    snapshot: dict[str, Any] = {"at_s": round(elapsed, 1)}
                    for label, jid in job_ids.items():
                        if not jid:
                            continue
                        job = unpack(await session.call_tool("get_download_job", {"job_id": jid}))
                        snapshot[label] = {
                            "status": job.get("status"),
                            "phase": job.get("phase"),
                            "progress": job.get("progress"),
                            "completed_tracks": job.get("completed_tracks"),
                            "total_tracks": job.get("total_tracks"),
                            "worker_pid": job.get("worker_pid"),
                            "output_files": job.get("output_files"),
                        }
                        # Capture the authoritative worker pid (the one the worker reports itself).
                        if job.get("worker_pid") and reported_pids.get(label) is None:
                            reported_pids[label] = job.get("worker_pid")
                        # Capture the final state of each job as it leaves 'running'.
                        if job.get("status") != "running" and not evidence.get(f"final_{label}"):
                            evidence[f"final_{label}"] = job
                    # Authoritative "two separate worker processes" check, once both workers reported in.
                    if not reported_workers_checked and all(reported_pids.get(label) for label in job_ids):
                        rpids = [reported_pids[label] for label in job_ids]
                        evidence["two_separate_workers"] = {
                            "distinct_job_ids": distinct,
                            "reported_worker_pids": rpids,
                            "distinct_worker_pids": len(set(rpids)) == len(JOBS),
                            "workers_alive": [process_alive(p) for p in rpids],
                        }
                        print(f"two separate workers: reported worker pids={rpids}")
                        if len(set(rpids)) != len(JOBS):
                            failures.append(f"the two jobs share a worker process: {rpids}")
                        if not all(process_alive(p) for p in rpids):
                            failures.append(f"a reported worker process is not alive: {rpids}")
                        reported_workers_checked = True
                    poll_trace.append(snapshot)
                    print(
                        f"  poll {snapshot['at_s']:>6.1f}s: "
                        + " | ".join(
                            f"{label}={s['status']} {s['progress']}% phase={s['phase']!r} "
                            f"tracks={s['completed_tracks']}/{s['total_tracks']}"
                            for label, s in snapshot.items()
                            if label != "at_s"
                        )
                    )

                    # Restart mid-flight once both jobs have been seen running with progress.
                    if not restarted and elapsed >= RESTART_AFTER_S:
                        running_now = [label for label in job_ids if snapshot.get(label, {}).get("status") == "running"]
                        if running_now:
                            print(f"  -> restarting MCP server mid-flight (jobs still running: {running_now})")
                            evidence["restart_at_s"] = round(elapsed, 1)
                            evidence["restart_running_jobs"] = running_now
                            restarted = True
                            break  # leave server A's session; server B takes over below

                evidence["poll_trace_server_A"] = poll_trace

                if not restarted:
                    # Both finished before the restart window; still record that they completed.
                    print("  (jobs finished before the restart window; restarting anyway to test read-back)")
                    evidence["restart_at_s"] = round(time.monotonic() - t0, 1)
                    restarted = True

    # ---- Prove the workers outlived server A, then start server B and read the store back ----
    await anyio.sleep(1.0)
    # Use the authoritative worker-reported pids (falling back to the spawn hints if somehow unset).
    alive_source = reported_pids if any(reported_pids.values()) else worker_pids
    after_a = {label: process_alive(pid) for label, pid in alive_source.items() if pid}
    evidence["workers_alive_after_server_A_exit"] = after_a
    print(f"worker processes alive after server A exited: {after_a}")
    if not after_a or not all(after_a.values()):
        failures.append(f"worker processes did not survive the server restart: {after_a}")

    err_b = EVIDENCE_DIR / "mcp_multiprocess_serverB_stderr.log"
    with open(err_b, "w", encoding="utf-8", errors="replace") as errlog:
        async with stdio_client(server_params, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as session:
                init = await session.initialize()
                evidence["server_B_initialize"] = {
                    "server": init.server_info.model_dump() if init.server_info else None,
                }
                print(f"server B initialize: {evidence['server_B_initialize']['server']}")

                # The new server must list the in-flight jobs from the durable store.
                listed = unpack(await session.call_tool("list_download_jobs", {"service": SERVICE}))
                listed_ids = {j.get("job_id") for j in listed.get("jobs", [])}
                evidence["server_B_listed"] = {
                    "count": listed.get("count"),
                    "job_ids": sorted(listed_ids),
                    "our_jobs_seen": {label: jid in listed_ids for label, jid in job_ids.items() if jid},
                }
                print(
                    f"server B list_download_jobs: {listed.get('count')} job(s); ours seen="
                    f"{evidence['server_B_listed']['our_jobs_seen']}"
                )
                for label, jid in job_ids.items():
                    if jid and jid not in listed_ids:
                        failures.append(f"{label}: job {jid} not visible to the restarted server")

                # Read each job back and keep polling until it finishes under server B. Once both
                # jobs are confirmed running under the restarted server (their in-flight progress
                # survived the restart), cancel one to exercise the durable cancel path.
                finals: dict[str, dict[str, Any]] = {}
                cancel_sent = False
                restart_progress = {
                    label: ((evidence.get("poll_trace_server_A") or [{}])[-1].get(label, {}).get("progress"))
                    for label in job_ids
                }
                active_jobs = sum(1 for jid in job_ids.values() if jid)
                deadline = time.monotonic() + POLL_TIMEOUT_S
                while time.monotonic() < deadline:
                    pending = False
                    running_now = 0
                    for label, jid in job_ids.items():
                        if not jid or finals.get(label):
                            continue
                        job = unpack(await session.call_tool("get_download_job", {"job_id": jid}))
                        if job.get("status") == "running":
                            pending = True
                            running_now += 1
                            finals[label] = job  # keep the latest running snapshot
                            if f"progress_after_restart_{label}" not in evidence:
                                evidence[f"progress_after_restart_{label}"] = job.get("progress")
                        else:
                            finals[label] = job
                            print(
                                f"  server B: {label} {jid} -> {job.get('status')} "
                                f"files={len((job.get('result') or {}).get('files') or [])}"
                            )
                    # Cancel job2 once both jobs are confirmed running under the restarted server.
                    if not cancel_sent and running_now == active_jobs:
                        cancel_result = unpack(await session.call_tool("cancel_download", {"job_id": job_ids["job2"]}))
                        cancel_sent = bool(cancel_result.get("cancelled"))
                        evidence["cancel_under_server_B"] = cancel_result
                        print(
                            f"  server B: cancel_download(job2) accepted={cancel_sent}: {cancel_result.get('message')}"
                        )
                    if not pending:
                        break
                    await anyio.sleep(POLL_INTERVAL_S)

                evidence["progress_at_restart"] = restart_progress
                evidence["server_B_finals"] = finals
                for label, job in finals.items():
                    result = job.get("result") or {}
                    files = result.get("files") or []
                    status = job.get("status")
                    if label == "job2" and cancel_sent:
                        # The cancelled job must report 'stopped' with the durable cancel flag set.
                        if status != "stopped":
                            failures.append(f"job2: cancelled job finished with status {status!r}, expected 'stopped'")
                        if not job.get("cancel_requested"):
                            failures.append("job2: cancel_requested was not persisted on the job")
                    else:
                        if status != "completed":
                            failures.append(f"{label}: finished with status {status!r}, expected 'completed'")
                        if not files:
                            failures.append(f"{label}: completed job wrote no files")
                        if result.get("error") is not None:
                            failures.append(f"{label}: result carries an error: {result['error']!r}")
                # Progress must not regress across the restart for the job that kept running.
                before, after = restart_progress.get("job1"), evidence.get("progress_after_restart_job1")
                if isinstance(before, (int, float)) and isinstance(after, (int, float)) and after < before:
                    failures.append(f"job1: progress regressed across the MCP restart ({before} -> {after})")

    # Cross-check the durable store on disk matches what the servers reported.
    store_jobs = {j.get("job_id"): j for j in read_store_jobs()}
    evidence["store_on_disk"] = {
        jid: {
            "status": store_jobs[jid].get("status"),
            "worker_pid": store_jobs[jid].get("worker_pid"),
            "progress": store_jobs[jid].get("progress"),
        }
        for jid in job_ids.values()
        if jid and jid in store_jobs
    }
    print(f"durable store on disk: {evidence['store_on_disk']}")
    for label, jid in job_ids.items():
        if jid and jid not in store_jobs:
            failures.append(f"{label}: job {jid} missing from the durable store on disk")

    evidence["failures"] = failures
    evidence["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    evidence_path = EVIDENCE_DIR / "mcp_multiprocess_evidence.json"
    evidence_path.write_text(json.dumps(evidence, indent=1, default=str), encoding="utf-8")
    print(f"\nevidence: {evidence_path}")
    if failures:
        print("FAIL:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print(
        "PASS: two concurrent download_title jobs ran in two separate worker processes; both reported "
        "live progress via get_download_job; an MCP restart read both jobs and their in-flight progress "
        "back from the durable store with the workers still alive; cancelling one reported 'stopped' with "
        "the durable cancel flag while the other completed with files and no error."
    )
    return 0


if __name__ == "__main__":
    import anyio

    sys.exit(anyio.run(main))

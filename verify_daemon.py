"""End-to-end verification of `unshackle daemon` against a real server and real subprocesses.

Covers, with a real daemon process on 127.0.0.1:8787:
  0. parse_progress unit check (percent/speed/eta from a dl-style line)
  1. GET /api/daemon/health
  2. POST /api/daemon/commands with a trivial argv (["--version"])
  3. live WS streaming of that job's stdout/stderr + status events
  4. GET /api/daemon/jobs and GET /api/daemon/jobs/<id> (job completed, exit code)
  5. error paths: empty argv -> 400, unknown job -> 404 (via DaemonClient)
  6. DELETE /api/daemon/jobs/<id> cancels a RUNNING real download job
  7. Ctrl+Break shutdown: the daemon exits AND its running child process dies

Run:  uv run python verify_daemon.py   (from the unshackle/ directory)
"""

import asyncio
import ctypes
import json
import os
import signal
import subprocess
import sys
import threading
import time
from ctypes import wintypes
from dataclasses import asdict

from unshackle.commands.daemon import parse_progress
from unshackle.core.daemon_protocol import TERMINAL_STATUSES, DaemonClient, DaemonError

# The daemon's output carries Unicode (banner, box-drawing chars); this console is cp1252.
sys.stdout.reconfigure(encoding="utf-8", errors="replace")

HOST = "127.0.0.1"
PORT = 8787
BASE = f"http://{HOST}:{PORT}"

# A known-good ATVP title from earlier verification runs. `dl ATVP` is a service
# subcommand (its own options: --movie/--storefront/--device); common dl options
# would go on the top-level `dl` group before the subcommand. Keep the argv simple.
ATVP_TITLE = "umc.cmc.12l86ri6vfjlimw2m8b8dzszs"
DL_ARGV = ["dl", "ATVP", ATVP_TITLE]

failures: list[str] = []
evidence: dict[str, object] = {}


def check(name: str, ok: bool, detail: str = "") -> None:
    """Record one verification step; print it live so the run is observable."""
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail else ""))
    if not ok:
        failures.append(name)


def start_daemon() -> tuple[subprocess.Popen[str], list[str]]:
    """Spawn `python -m unshackle daemon` in its own process group (so Ctrl+C targets only it)."""
    proc = subprocess.Popen(
        [sys.executable, "-m", "unshackle", "daemon", "--host", HOST, "--port", str(PORT)],
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",  # the daemon emits ANSI/UTF-8; cp1252 would crash the drain thread
        errors="replace",
    )
    lines: list[str] = []

    def drain() -> None:
        for line in proc.stdout:
            lines.append(line.rstrip())

    threading.Thread(target=drain, daemon=True).start()
    return proc, lines


def windows_process_alive(pid: int) -> bool:
    """Whether a pid is still active on Windows (OpenProcess + GetExitCodeProcess)."""
    kernel32 = ctypes.windll.kernel32
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.ULONG)]
    handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if not handle:
        return False
    try:
        code = wintypes.ULONG(0)
        ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        return bool(ok) and code.value == 259  # STILL_ACTIVE
    finally:
        kernel32.CloseHandle(handle)


async def wait_health(client: DaemonClient, daemon: subprocess.Popen[str]) -> dict[str, object] | None:
    """Poll health until the daemon answers or dies."""
    for _ in range(60):
        try:
            return await client.health()
        except DaemonError:
            if daemon.poll() is not None:
                return None
            await asyncio.sleep(0.5)
    return None


async def stream_until_terminal(client: DaemonClient, job_id: str, limit: int = 90) -> list[dict[str, object]]:
    """Collect WS events until a terminal status (or the deadline)."""
    messages: list[dict[str, object]] = []
    deadline = time.time() + limit
    async for msg in client.stream(job_id):
        messages.append(msg)
        data = msg.get("data")
        if msg.get("type") == "status" and isinstance(data, dict) and data.get("status") in TERMINAL_STATUSES:
            break
        if time.time() > deadline:
            break
    return messages


async def main() -> int:
    # 0. Progress parsing, straight from the shipping function.
    sample = parse_progress("Downloading track 3/21 at 45% - 12.5 MB/s - ETA 01:23:45")
    check(
        "parse_progress extracts percent/speed/eta",
        sample == {"percent": 45.0, "speed": "12.5 MB/s", "eta": "01:23:45"},
        str(sample),
    )

    daemon, daemon_lines = start_daemon()
    print(f"daemon started (pid {daemon.pid}); waiting for health...")
    try:
        async with DaemonClient(BASE) as client:
            # 1. Health.
            health = await wait_health(client, daemon)
            check("GET /health responds", health is not None and health.get("status") == "ok", json.dumps(health))
            check(
                "health carries version/active_jobs/concurrency",
                bool(health)
                and bool(health.get("version"))
                and health.get("active_jobs") == 0
                and health.get("concurrency") == 4,
                json.dumps(health),
            )
            evidence["health"] = health

            # 2. POST /commands with a trivial argv.
            job = await client.submit(["--version"])
            check(
                "POST /commands returns job_id/status/ws_url",
                bool(job.get("job_id"))
                and job.get("status") in ("queued", "running")
                and str(job.get("ws_url", "")).startswith("ws://"),
                json.dumps(job),
            )
            evidence["submit"] = job

            # 3. Live WS streaming of that job.
            messages = await stream_until_terminal(client, str(job["job_id"]))
            output_msgs = [m for m in messages if m.get("type") in ("stdout", "stderr")]
            terminal = any(
                m.get("type") == "status"
                and isinstance(m.get("data"), dict)
                and m["data"].get("status") in TERMINAL_STATUSES
                for m in messages
            ) or (bool(messages) and messages[0].get("data", {}).get("status") in TERMINAL_STATUSES)  # type: ignore[union-attr]
            check("WS streams live output lines", len(output_msgs) > 0, f"{len(output_msgs)} output event(s)")
            check("WS stream reaches a terminal status", terminal, f"{len(messages)} message(s) total")
            evidence["ws_sample"] = output_msgs[:3]
            evidence["ws_count"] = len(messages)

            # 4. GET /jobs and GET /jobs/<id>.
            jobs = await client.list_jobs()
            one = await client.get_job(str(job["job_id"]))
            check("GET /jobs lists the job", any(j.job_id == job["job_id"] for j in jobs), f"{len(jobs)} job(s)")
            check(
                "job completes with exit code 0", one.status == "done" and one.exit_code == 0, json.dumps(asdict(one))
            )
            evidence["job_final"] = asdict(one)

            # 5. Error paths through the client.
            try:
                await client.submit([])
                ok400 = False
            except DaemonError as e:
                ok400 = "400" in str(e)
            check("POST empty argv -> 400 DaemonError", ok400, "")
            try:
                await client.get_job("does-not-exist")
                ok404 = False
            except DaemonError as e:
                ok404 = "404" in str(e)
            check("GET unknown job -> 404 DaemonError", ok404, "")

            # 6. Cancel a RUNNING real download job.
            dl = await client.submit(DL_ARGV)
            await asyncio.sleep(6)  # let the download start
            at_cancel = await client.get_job(str(dl["job_id"]))
            await client.cancel(str(dl["job_id"]))
            final: object = None
            for _ in range(30):
                final = await client.get_job(str(dl["job_id"]))
                assert final is not None
                if final.status in TERMINAL_STATUSES:
                    break
                await asyncio.sleep(1)
            check(
                "DELETE cancels a running job",
                final is not None and getattr(final, "status", None) == "cancelled",
                f"status_at_cancel={at_cancel.status} final={getattr(final, 'status', None)}",
            )
            evidence["cancel"] = {"at_cancel": at_cancel.status, "final": getattr(final, "status", None)}

            # 7. Clean shutdown: Ctrl+Break exits the daemon AND kills its running children.
            # (CTRL_C_EVENT is not deliverable in a console-less session; CTRL_BREAK_EVENT
            # reaches the daemon's own process group and fires its console handler.)
            try:
                pre_health = await client.health()
                check("daemon healthy before shutdown test", pre_health.get("status") == "ok", json.dumps(pre_health))
            except DaemonError as e:
                check("daemon healthy before shutdown test", False, str(e))
            sh = await client.submit(DL_ARGV)
            await asyncio.sleep(2)
            sh_job = await client.get_job(str(sh["job_id"]))
            child_pid = sh_job.pid
            os.kill(daemon.pid, signal.CTRL_BREAK_EVENT)
            exited = False
            for _ in range(40):
                if daemon.poll() is not None:
                    exited = True
                    break
                await asyncio.sleep(0.5)
            check("SIGINT shuts the daemon down", exited, f"returncode={daemon.poll()}")
            await asyncio.sleep(1)  # give the child a moment to die
            check(
                "shutdown terminates the running child",
                child_pid is not None and not windows_process_alive(child_pid),
                f"child_pid={child_pid}",
            )
            evidence["shutdown"] = {"daemon_returncode": daemon.poll(), "child_pid": child_pid}
    except Exception as e:
        check("verification ran without an unexpected error", False, f"{type(e).__name__}: {e}")
    finally:
        if daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()

    print("\n--- daemon output (evidence) ---")
    for line in daemon_lines[-15:]:
        print(line)
    print("\n--- evidence ---")
    print(json.dumps(evidence, indent=2, default=str))
    print(f"\n{'ALL CHECKS PASSED' if not failures else f'FAILURES: {failures}'}")
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))

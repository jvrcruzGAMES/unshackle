"""unshackle daemon: an HTTP + WebSocket server that manages command subprocesses.

``unshackle daemon`` runs a standalone server (aiohttp - the same stack as
``unshackle serve``) that spawns ``unshackle <argv>`` subprocesses, one per
job, and streams their output back over HTTP and WebSocket. Clients submit
commands with ``POST /api/daemon/commands`` and follow a job's live progress
over ``WS /api/daemon/jobs/<id>/ws``; the shared contract (routes, statuses,
job shape, and a typed client) lives in :mod:`unshackle.core.daemon_protocol`.

Concurrency is capped (``--concurrency``, default 4): submissions beyond the
cap wait as ``queued`` jobs. The job registry is in-memory for the daemon's
lifetime - a restart loses the registry, but never the files a finished
download already wrote. Shutdown (SIGINT/SIGTERM, plus Windows console
events like Ctrl+Break) terminates every running child process.
"""

from __future__ import annotations

import asyncio
import logging
import re
import signal
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import asdict
from typing import Any

import click
from aiohttp import web

from unshackle.core import __version__
from unshackle.core.constants import context_settings
from unshackle.core.daemon_protocol import (
    DAEMON_COMMANDS,
    DAEMON_HEALTH,
    DAEMON_JOB,
    DAEMON_JOB_WS,
    DAEMON_JOBS,
    TERMINAL_STATUSES,
    JobInfo,
    JobStatus,
    ws_url_for,
)

log = logging.getLogger("daemon")

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8787
DEFAULT_CONCURRENCY = 4

SUBSCRIBER_QUEUE_SIZE = 512
"""Per-WebSocket message backlog; a subscriber that falls this far behind drops events."""

SHUTDOWN_GRACE_S = 5.0
"""How long shutdown waits for running children to exit after terminating them."""

_PERCENT = re.compile(r"(?<![\w.])(\d{1,3}(?:\.\d+)?)\s*%")
_SPEED = re.compile(r"(\d+(?:\.\d+)?)\s*([KMGT]i?B/s)")
_ETA = re.compile(r"\bETA\b[:\s]*([0-9]+:[0-9]{2}(?::[0-9]{2})?)", re.IGNORECASE)

_CONSOLE_CTRL_HANDLER: Any = None
"""The ctypes console-control callback; ctypes drops it unless we keep a reference alive."""


def _install_console_ctrl_handler(trigger: Callable[[], None]) -> None:
    """Register a raw Windows console-control handler (win32 only).

    Catches Ctrl+C, Ctrl+Break, console close, logoff and system shutdown -
    events asyncio's add_signal_handler cannot see on Windows - and routes
    them to ``trigger``, which marshals onto the event loop.
    """
    global _CONSOLE_CTRL_HANDLER
    from ctypes import CFUNCTYPE, windll
    from ctypes.wintypes import BOOL, DWORD

    def handler(ctrl_type: int) -> bool:
        trigger()
        return True  # event handled: stop the chain before CPython's default processing

    callback_type = CFUNCTYPE(BOOL, DWORD)
    _CONSOLE_CTRL_HANDLER = callback_type(handler)
    windll.kernel32.SetConsoleCtrlHandler(_CONSOLE_CTRL_HANDLER, True)


def install_shutdown_handlers(loop: asyncio.AbstractEventLoop, on_shutdown: Callable[[], None]) -> None:
    """Route SIGINT/SIGTERM - plus Windows console events - to ``on_shutdown`` on the event loop.

    ``loop.add_signal_handler`` is unimplemented on Windows, so there we fall
    back to ``signal.signal`` plus a raw console-control handler; elsewhere
    the loop's own signal support is used.
    """

    def trigger() -> None:
        loop.call_soon_threadsafe(on_shutdown)

    if sys.platform == "win32":
        signal.signal(signal.SIGINT, lambda *_: trigger())
        signal.signal(signal.SIGTERM, lambda *_: trigger())
        if hasattr(signal, "SIGBREAK"):  # Windows-only console event (Ctrl+Break)
            signal.signal(signal.SIGBREAK, lambda *_: trigger())
        _install_console_ctrl_handler(trigger)
    else:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, trigger)


def parse_progress(line: str) -> dict[str, Any] | None:
    """Best-effort structured progress fields (percent/speed/eta) from one ``dl`` output line.

    Returns the fields the line carries, or ``None`` when it carries none. Raw
    stdout/stderr is always streamed regardless of this parse.
    """
    data: dict[str, Any] = {}
    if match := _PERCENT.search(line):
        data["percent"] = float(match.group(1))
    if match := _SPEED.search(line):
        data["speed"] = f"{match.group(1)} {match.group(2)}"
    if match := _ETA.search(line):
        data["eta"] = match.group(1)
    return data or None


class Job:
    """One managed subprocess: its registry record, live process, and WS subscribers."""

    def __init__(self, job_id: str, argv: list[str], options: dict[str, Any]) -> None:
        self.info = JobInfo(job_id=job_id, argv=list(argv), status=JobStatus.QUEUED.value, created_at=time.time())
        self.options = options
        self.process: asyncio.subprocess.Process | None = None
        self.manage_task: asyncio.Task[None] | None = None
        self.cancel_requested = False
        self.subscribers: list[asyncio.Queue[dict[str, Any]]] = []

    def to_dict(self) -> dict[str, Any]:
        """The job as an HTTP payload: the JobInfo contract plus its options and child pid."""
        data = asdict(self.info)
        data["options"] = self.options
        data["pid"] = self.process.pid if self.process is not None else None
        return data

    def set_status(self, status: JobStatus) -> None:
        """Move the job to a new status, timestamp it, and broadcast the change."""
        self.info.status = status.value
        if status is JobStatus.RUNNING:
            self.info.started_at = time.time()
        elif status in (JobStatus.DONE, JobStatus.FAILED, JobStatus.CANCELLED):
            self.info.finished_at = time.time()
        self.broadcast({"type": "status", "data": {"job_id": self.info.job_id, "status": status.value}})

    def broadcast(self, message: dict[str, Any]) -> None:
        """Fan one event out to every connected WebSocket of this job."""
        for queue in list(self.subscribers):
            try:
                queue.put_nowait(message)
            except asyncio.QueueFull:
                log.debug("job %s: subscriber queue full, dropping a %s event", self.info.job_id, message.get("type"))


class DaemonManager:
    """The job registry: submits jobs, caps concurrency, runs and tracks the subprocesses."""

    def __init__(self, concurrency: int = DEFAULT_CONCURRENCY) -> None:
        self.concurrency = max(1, concurrency)
        self.jobs: dict[str, Job] = {}
        self._slots = asyncio.Semaphore(self.concurrency)
        self._stopping = False

    def submit(self, argv: list[str], options: dict[str, Any] | None = None) -> Job:
        """Register a job and start managing it; returns it immediately, still queued."""
        job = Job(uuid.uuid4().hex[:12], list(argv), options or {})
        self.jobs[job.info.job_id] = job
        job.manage_task = asyncio.create_task(self._manage(job), name=f"daemon-job-{job.info.job_id}")
        return job

    def cancel(self, job_id: str) -> Job | None:
        """Terminate a running job, or cancel one still queued. None when the job is unknown."""
        job = self.jobs.get(job_id)
        if job is None:
            return None
        if job.info.status in TERMINAL_STATUSES:
            return job
        job.cancel_requested = True
        if job.info.status == JobStatus.QUEUED.value:
            job.set_status(JobStatus.CANCELLED)
        elif job.info.status == JobStatus.RUNNING.value and job.process is not None and job.process.returncode is None:
            job.process.terminate()
        return job

    async def shutdown(self) -> None:
        """Terminate every running child and cancel queued jobs; the app's on_cleanup hook."""
        self._stopping = True
        for job in list(self.jobs.values()):
            if job.info.status == JobStatus.QUEUED.value:
                job.set_status(JobStatus.CANCELLED)
            elif (
                job.info.status == JobStatus.RUNNING.value
                and job.process is not None
                and job.process.returncode is None
            ):
                job.cancel_requested = True
                job.process.terminate()
        children = [
            job.process.wait()
            for job in self.jobs.values()
            if job.process is not None and job.process.returncode is None
        ]
        if children:
            log.info(f"daemon shutdown: waiting up to {SHUTDOWN_GRACE_S}s for {len(children)} child process(es)")
            await asyncio.gather(*children, return_exceptions=True)

    async def _manage(self, job: Job) -> None:
        """Wait for a concurrency slot, then run the job's subprocess to completion."""
        async with self._slots:
            if self._stopping or job.cancel_requested:
                if job.info.status != JobStatus.CANCELLED.value:
                    job.set_status(JobStatus.CANCELLED)
                return
            job.set_status(JobStatus.RUNNING)
            await self._run(job)

    async def _run(self, job: Job) -> None:
        """Spawn ``unshackle <argv>``, pump both output streams, and record the outcome."""
        command = [sys.executable, "-m", "unshackle", *job.info.argv]
        log.info(f"job {job.info.job_id}: spawning {' '.join(command)}")
        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as e:
            job.info.exit_code = -1
            job.set_status(JobStatus.FAILED)
            job.broadcast({"type": "status", "data": {"job_id": job.info.job_id, "status": "failed", "error": str(e)}})
            return
        job.process = process
        async with asyncio.TaskGroup() as group:
            group.create_task(self._pump(job, process.stdout, "stdout"))
            group.create_task(self._pump(job, process.stderr, "stderr"))
        exit_code = await process.wait()
        job.info.exit_code = exit_code
        if job.cancel_requested:
            job.set_status(JobStatus.CANCELLED)
        elif exit_code == 0:
            job.set_status(JobStatus.DONE)
        else:
            job.set_status(JobStatus.FAILED)
        log.info(f"job {job.info.job_id}: exited with code {exit_code} ({job.info.status})")

    async def _pump(self, job: Job, stream: asyncio.StreamReader | None, kind: str) -> None:
        """Stream one pipe of the job's output, parsing best-effort progress from each line."""
        if stream is None:
            return
        while True:
            line = await stream.readline()
            if not line:
                return
            text = line.decode("utf-8", errors="replace").rstrip("\r\n")
            job.broadcast({"type": kind, "data": text})
            progress = parse_progress(text)
            if progress is not None:
                job.info.progress = {**(job.info.progress or {}), **progress}
                job.broadcast({"type": "progress", "data": job.info.progress})


@web.middleware
async def json_error_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
    """Turn unhandled handler exceptions into a JSON 500 instead of a bare error page."""
    try:
        return await handler(request)
    except web.HTTPException:
        raise
    except Exception as e:
        log.exception(f"daemon handler failed for {request.method} {request.path}")
        return web.json_response({"error": f"{type(e).__name__}: {e}"}, status=500)


def _job_ws_url(request: web.Request, job_id: str) -> str:
    """The absolute WS URL for a job, as seen by the client that made the request."""
    origin = f"{request.scheme}://{request.url.host}"
    if request.url.port:
        origin += f":{request.url.port}"
    return ws_url_for(origin, job_id)


def build_app(manager: DaemonManager) -> web.Application:
    """Wire the daemon's HTTP + WebSocket routes onto an aiohttp application."""
    app = web.Application(middlewares=[json_error_middleware])
    app["daemon"] = manager

    async def health(request: web.Request) -> web.Response:
        jobs = manager.jobs.values()
        return web.json_response(
            {
                "status": "ok",
                "version": __version__,
                "active_jobs": sum(1 for job in jobs if job.info.status == JobStatus.RUNNING.value),
                "queued_jobs": sum(1 for job in jobs if job.info.status == JobStatus.QUEUED.value),
                "concurrency": manager.concurrency,
            }
        )

    async def submit_command(request: web.Request) -> web.Response:
        try:
            payload = await request.json()
        except ValueError:
            return web.json_response({"error": "request body must be JSON"}, status=400)
        if not isinstance(payload, dict):
            return web.json_response({"error": "request body must be a JSON object"}, status=400)
        argv = payload.get("argv")
        if not isinstance(argv, list) or not argv or not all(isinstance(item, str) for item in argv):
            return web.json_response({"error": "argv must be a non-empty list of strings"}, status=400)
        options = payload.get("options", {})
        if not isinstance(options, dict):
            return web.json_response({"error": "options must be a JSON object"}, status=400)
        job = manager.submit(argv, options)
        return web.json_response(
            {
                "job_id": job.info.job_id,
                "status": job.info.status,
                "ws_url": _job_ws_url(request, job.info.job_id),
            },
            status=201,
        )

    async def list_jobs(request: web.Request) -> web.Response:
        jobs = [job.to_dict() for job in manager.jobs.values()]
        return web.json_response({"jobs": jobs, "count": len(jobs)})

    async def get_job(request: web.Request) -> web.Response:
        job = manager.jobs.get(request.match_info["job_id"])
        if job is None:
            return web.json_response({"error": f"no job {request.match_info['job_id']}"}, status=404)
        return web.json_response(job.to_dict())

    async def cancel_job(request: web.Request) -> web.Response:
        job = manager.cancel(request.match_info["job_id"])
        if job is None:
            return web.json_response({"error": f"no job {request.match_info['job_id']}"}, status=404)
        return web.json_response(job.to_dict())

    async def job_ws(request: web.Request) -> web.WebSocketResponse:
        job = manager.jobs.get(request.match_info["job_id"])
        if job is None:
            raise web.HTTPNotFound(reason=f"no job {request.match_info['job_id']}")
        ws = web.WebSocketResponse(heartbeat=30.0)
        await ws.prepare(request)
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=SUBSCRIBER_QUEUE_SIZE)
        job.subscribers.append(queue)
        try:
            await ws.send_json(
                {
                    "type": "status",
                    "data": {
                        "job_id": job.info.job_id,
                        "status": job.info.status,
                        "progress": job.info.progress,
                        "snapshot": True,
                    },
                }
            )
            if job.info.status not in TERMINAL_STATUSES:
                while not ws.closed:
                    message = await queue.get()
                    await ws.send_json(message)
                    data = message.get("data")
                    if (
                        message.get("type") == "status"
                        and isinstance(data, dict)
                        and data.get("status") in TERMINAL_STATUSES
                    ):
                        break
        except (ConnectionResetError, asyncio.CancelledError):
            pass  # the client went away mid-stream; handler_cancellation cancels us on disconnect
        finally:
            if queue in job.subscribers:
                job.subscribers.remove(queue)
        return ws

    async def shutdown_app(app: web.Application) -> None:
        """on_cleanup callback: aiohttp passes the app, the manager only needs itself."""
        await manager.shutdown()

    app.router.add_get(DAEMON_HEALTH, health)
    app.router.add_post(DAEMON_COMMANDS, submit_command)
    app.router.add_get(DAEMON_JOBS, list_jobs)
    app.router.add_get(DAEMON_JOB, get_job)
    app.router.add_delete(DAEMON_JOB, cancel_job)
    app.router.add_get(DAEMON_JOB_WS, job_ws)
    app.on_cleanup.append(shutdown_app)
    return app


async def run_daemon(host: str, port: int, concurrency: int) -> None:
    """Serve until SIGINT/SIGTERM (or a Windows console event), terminating children on the way out.

    Drives the same AppRunner + TCPSite primitives ``web.run_app`` uses
    internally, but with an explicit shutdown event: ``add_signal_handler``
    is unimplemented on Windows, so aiohttp's built-in graceful exit never
    fires there and the daemon owns its lifecycle instead.
    """
    manager = DaemonManager(concurrency)
    app = build_app(manager)
    runner = web.AppRunner(app, handle_signals=False, handler_cancellation=True)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    log.info(f"unshackle daemon v{__version__} listening on http://{host}:{port} (concurrency={concurrency})")

    shutdown = asyncio.Event()
    install_shutdown_handlers(asyncio.get_running_loop(), shutdown.set)
    await shutdown.wait()

    log.info("unshackle daemon: shutdown requested, terminating child processes")
    await runner.cleanup()  # stops the site, fires app.on_cleanup -> manager.shutdown()


@click.command("daemon", context_settings=context_settings)
@click.option("-h", "--host", default=DEFAULT_HOST, show_default=True, help="Interface address to bind the daemon to.")
@click.option("-p", "--port", default=DEFAULT_PORT, show_default=True, type=int, help="Port the daemon listens on.")
@click.option(
    "--concurrency",
    default=DEFAULT_CONCURRENCY,
    show_default=True,
    type=int,
    help="Maximum number of job subprocesses running at once; extra jobs wait as queued.",
)
def cli(host: str, port: int, concurrency: int) -> None:
    """Run the unshackle daemon: an HTTP + WebSocket server managing command subprocesses."""
    asyncio.run(run_daemon(host, port, concurrency))


# The daemon command always starts a local daemon, even when the CLI itself runs
# in remote mode (--daemon <addr>): it does not delegate to a remote daemon.
cli.daemon_local = True  # type: ignore[attr-defined]

# The command auto-loader looks the command up by the module's stem name, so
# ``commands/daemon.py`` must also expose it as ``daemon``.
daemon = cli

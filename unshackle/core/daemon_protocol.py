"""The shared contract between the unshackle daemon server and its clients.

``unshackle daemon`` (``commands/daemon.py``) serves the routes below. The
``--daemon`` remote mode of the base CLI and the MCP server's delegation mode
import :class:`DaemonClient` and the job shapes from here, so server and
clients cannot drift apart.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from enum import Enum
from typing import Any

import aiohttp

DAEMON_HEALTH = "/api/daemon/health"
DAEMON_COMMANDS = "/api/daemon/commands"
DAEMON_JOBS = "/api/daemon/jobs"
DAEMON_JOB = "/api/daemon/jobs/{job_id}"
DAEMON_JOB_WS = "/api/daemon/jobs/{job_id}/ws"


class JobStatus(str, Enum):
    """The lifecycle of one daemon-managed subprocess."""

    QUEUED = "queued"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_STATUSES = frozenset({JobStatus.DONE.value, JobStatus.FAILED.value, JobStatus.CANCELLED.value})
"""Statuses after which a job produces no further events."""


@dataclass
class JobInfo:
    """One managed job, as reported by the daemon's HTTP API."""

    job_id: str
    argv: list[str]
    status: str
    created_at: float
    started_at: float | None = None
    finished_at: float | None = None
    exit_code: int | None = None
    progress: dict[str, Any] | None = None
    pid: int | None = None


def job_info_from_dict(data: dict[str, Any]) -> JobInfo:
    """Build a :class:`JobInfo` from an HTTP payload, ignoring keys outside the contract."""
    known = {field.name for field in dataclasses.fields(JobInfo)}
    return JobInfo(**{key: value for key, value in data.items() if key in known})


def ws_url_for(base_url: str, job_id: str) -> str:
    """The job's WebSocket URL, derived from the daemon's HTTP base URL."""
    base = base_url.rstrip("/")
    scheme = "wss" if base.startswith("https://") else "ws"
    host = base.split("://", 1)[-1]
    return f"{scheme}://{host}{DAEMON_JOB_WS.format(job_id=job_id)}"


class DaemonError(RuntimeError):
    """The daemon answered with an error, or could not be reached."""


class DaemonClient:
    """HTTP + WebSocket client for a running ``unshackle daemon``.

    Example::

        async with DaemonClient("http://127.0.0.1:8787") as client:
            job = await client.submit(["dl", "ATVP", "umc.cmc.example"])
            async for message in client.stream(job["job_id"]):
                print(message["type"], message["data"])
    """

    def __init__(self, base_url: str, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> DaemonClient:
        await self._ensure_session()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the underlying HTTP session, if one was opened."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.timeout))
        return self._session

    async def _request(self, method: str, url: str, **kwargs: Any) -> Any:
        """One HTTP call: raises :class:`DaemonError` on a non-2xx answer, a connection failure, or a timeout."""
        session = await self._ensure_session()
        try:
            async with session.request(method, url, **kwargs) as response:
                body = await response.text()
                if response.status >= 400:
                    raise DaemonError(f"{method} {url} failed: HTTP {response.status} - {body[:300]}")
                try:
                    return json.loads(body)
                except json.JSONDecodeError:
                    return {"raw": body}
        except TimeoutError as e:
            raise DaemonError(f"daemon at {self.base_url} timed out after {self.timeout}s") from e
        except aiohttp.ClientError as e:
            raise DaemonError(f"daemon at {self.base_url} unreachable: {type(e).__name__}: {e}") from e

    async def health(self) -> dict[str, Any]:
        """``GET /api/daemon/health`` - liveness, version, and capacity of the daemon."""
        result = await self._request("GET", self.base_url + DAEMON_HEALTH)
        if not isinstance(result, dict):
            raise DaemonError(f"health returned an unexpected payload: {result!r}")
        return result

    async def submit(self, argv: list[str], options: dict[str, Any] | None = None) -> dict[str, Any]:
        """``POST /api/daemon/commands`` - spawn ``unshackle <argv>`` as a managed job.

        Returns ``{"job_id", "status", "ws_url"}`` immediately; the job runs detached from the caller.
        """
        payload = {"argv": list(argv), "options": options or {}}
        result = await self._request("POST", self.base_url + DAEMON_COMMANDS, json=payload)
        if not isinstance(result, dict):
            raise DaemonError(f"submit returned an unexpected payload: {result!r}")
        return result

    async def list_jobs(self) -> list[JobInfo]:
        """``GET /api/daemon/jobs`` - every job the daemon knows about, in submission order."""
        data = await self._request("GET", self.base_url + DAEMON_JOBS)
        jobs = data.get("jobs", []) if isinstance(data, dict) else data
        if not isinstance(jobs, list):
            raise DaemonError(f"list_jobs returned an unexpected payload: {data!r}")
        return [job_info_from_dict(job) for job in jobs if isinstance(job, dict)]

    async def get_job(self, job_id: str) -> JobInfo:
        """``GET /api/daemon/jobs/<id>`` - one job by id."""
        data = await self._request("GET", self.base_url + DAEMON_JOB.format(job_id=job_id))
        if not isinstance(data, dict):
            raise DaemonError(f"get_job returned an unexpected payload: {data!r}")
        return job_info_from_dict(data)

    async def cancel(self, job_id: str) -> dict[str, Any]:
        """``DELETE /api/daemon/jobs/<id>`` - terminate the job's subprocess (or cancel it while queued)."""
        result = await self._request("DELETE", self.base_url + DAEMON_JOB.format(job_id=job_id))
        if not isinstance(result, dict):
            raise DaemonError(f"cancel returned an unexpected payload: {result!r}")
        return result

    async def stream(self, job_id: str) -> AsyncIterator[dict[str, Any]]:
        """``WS /api/daemon/jobs/<id>/ws`` - iterate the job's events until it reaches a terminal status.

        Yields one decoded message per event: ``{"type": "stdout"|"stderr"|"progress"|"status", "data": ...}``.
        The first message is a snapshot of the job's current state, so late subscribers still see where it stands.
        """
        session = await self._ensure_session()
        url = ws_url_for(self.base_url, job_id)
        try:
            # No explicit timeout: the session timeout bounds the connection phase only, so a job
            # that runs for minutes can stream for its whole life (ws_receive defaults to None).
            ws = await session.ws_connect(url)
        except aiohttp.ClientError as e:
            raise DaemonError(f"could not open the job websocket {url}: {type(e).__name__}: {e}") from e
        try:
            async for message in ws:
                if message.type is aiohttp.WSMsgType.TEXT:
                    try:
                        yield json.loads(message.data)
                    except json.JSONDecodeError:
                        yield {"type": "raw", "data": message.data}
                elif message.type is aiohttp.WSMsgType.ERROR:
                    raise DaemonError(f"the job websocket {url} errored: {ws.exception()}")
                elif message.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                    return
        finally:
            if not ws.closed:
                await ws.close()

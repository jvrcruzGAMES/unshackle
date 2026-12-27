"""The base ``--daemon`` remote-execution mechanism of the unshackle CLI.

``unshackle --daemon URL <subcmd>`` forwards the whole command to an Unshackle daemon and streams
the job back; a subcommand that opts out with ``daemon_local = True`` runs locally instead. These
tests exercise the group's ``invoke`` override and the forwarding helper with a stand-in client,
so no live daemon is required.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import click
import pytest
from click.testing import CliRunner

from unshackle.core import commands as commands_module
from unshackle.core import daemon_protocol as daemon_protocol_module
from unshackle.core.__main__ import main


class FakeDaemonClient:
    """A stand-in for :class:`DaemonClient`: records the submission and replays fixed job events."""

    last: FakeDaemonClient | None = None
    exit_code: int | None = 7
    final_status: str = "done"

    def __init__(self, base_url: str, timeout: float = 30.0) -> None:
        self.base_url = base_url
        self.submitted_argv: list[str] | None = None
        FakeDaemonClient.last = self

    async def __aenter__(self) -> FakeDaemonClient:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    async def close(self) -> None:
        pass

    async def submit(self, argv: list[str], options: dict[str, Any] | None = None) -> dict[str, Any]:
        self.submitted_argv = list(argv)
        return {"job_id": "job-1", "status": "queued", "ws_url": "ws://daemon.test/jobs/job-1/ws"}

    async def stream(self, job_id: str):
        for event in (
            {"type": "status", "data": {"job_id": "job-1", "status": "running"}},
            {"type": "stdout", "data": "remote stdout line"},
            {"type": "stderr", "data": "remote stderr line"},
            {"type": "progress", "data": {"percent": 42.0, "speed": "3 MB/s", "eta": "00:09"}},
            {"type": "status", "data": {"job_id": "job-1", "status": self.final_status}},
        ):
            yield event

    async def get_job(self, job_id: str) -> SimpleNamespace:
        return SimpleNamespace(exit_code=self.exit_code)


def _make_command(name: str, daemon_local: bool = False) -> tuple[click.Command, dict[str, Any]]:
    """A minimal click command that records the context it was invoked with, for assertions."""
    recorded: dict[str, Any] = {}

    @click.command(name=name)
    @click.pass_context
    def cmd(ctx: click.Context, **kwargs: Any) -> None:
        recorded["obj"] = ctx.obj
        recorded["called"] = True

    cmd.daemon_local = daemon_local
    return cmd, recorded


def test_help_lists_daemon_option() -> None:
    result = CliRunner().invoke(main, ["--help"])
    assert result.exit_code == 0
    assert "--daemon" in result.output
    assert "URL" in result.output


def test_daemon_forwards_command_and_streams_result(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(daemon_protocol_module, "DaemonClient", FakeDaemonClient)
    cmd, _ = _make_command("fwcmd", daemon_local=False)
    monkeypatch.setitem(commands_module.MODULES, "fwcmd", cmd)

    result = CliRunner().invoke(main, ["--daemon", "http://daemon.test", "fwcmd", "arg1", "--opt", "val"])

    client = FakeDaemonClient.last
    assert client is not None
    assert client.base_url == "http://daemon.test"
    # The forwarded argv is the subcommand plus its args, with --daemon stripped by the group parse.
    assert client.submitted_argv == ["fwcmd", "arg1", "--opt", "val"]
    assert "remote stdout line" in result.stdout
    assert "percent=42.0" in result.stdout
    assert "remote stderr line" in result.stderr
    assert result.exit_code == 7


def test_daemon_local_command_runs_locally(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_forward(*args: object, **kwargs: object) -> None:
        raise AssertionError("forward_to_daemon must not run for a daemon_local command")

    monkeypatch.setattr(commands_module, "forward_to_daemon", no_forward)
    cmd, recorded = _make_command("localcmd", daemon_local=True)
    monkeypatch.setitem(commands_module.MODULES, "localcmd", cmd)

    result = CliRunner().invoke(main, ["--daemon", "http://daemon.test", "localcmd"])

    assert result.exit_code == 0
    assert recorded.get("called") is True
    # The daemon address is handed to the command through ctx.obj.
    assert recorded.get("obj") == "http://daemon.test"


def test_without_daemon_runs_locally(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_forward(*args: object, **kwargs: object) -> None:
        raise AssertionError("forward_to_daemon must not run without --daemon")

    monkeypatch.setattr(commands_module, "forward_to_daemon", no_forward)
    cmd, recorded = _make_command("plaincmd", daemon_local=False)
    monkeypatch.setitem(commands_module.MODULES, "plaincmd", cmd)

    result = CliRunner().invoke(main, ["plaincmd"])

    assert result.exit_code == 0
    assert recorded.get("called") is True


def test_exit_code_falls_back_to_streamed_status(monkeypatch: pytest.MonkeyPatch) -> None:
    class FallbackClient(FakeDaemonClient):
        exit_code: int | None = None  # the job record carries no exit code ...
        final_status: str = "failed"  # ... so the streamed status decides.

    monkeypatch.setattr(daemon_protocol_module, "DaemonClient", FallbackClient)
    code = commands_module.forward_to_daemon("http://daemon.test", ["dl", "EXAMPLE"])
    assert code == 1

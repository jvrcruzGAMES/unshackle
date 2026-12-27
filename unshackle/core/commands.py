import asyncio
import logging
import sys
from pathlib import Path
from typing import Any

import click

from unshackle.core.config import config
from unshackle.core.utilities import import_module_by_path

log = logging.getLogger("commands")

COMMANDS = sorted(
    (path for path in config.directories.commands.glob("*.py") if path.stem.lower() != "__init__"), key=lambda x: x.stem
)


def load_command(path: Path) -> click.Command:
    """Load one command module, returning its stem-named attribute.

    Raises a concise, single-line error naming the command and the real cause so
    a broken command never surfaces as a raw traceback pointing at the loader.
    """
    try:
        module = import_module_by_path(path)
    except Exception as e:
        raise RuntimeError(f"{path.stem}: failed to import - {type(e).__name__}: {e} ({path})") from e
    try:
        return getattr(module, path.stem)
    except AttributeError as e:
        raise RuntimeError(
            f"{path.stem}: no object named '{path.stem}' found in {path} - it must match the filename"
        ) from e


def load_commands(paths: list[Path]) -> tuple[dict[str, click.Command], list[str]]:
    """Load every command, returning the good ones plus a list of load errors.

    Importing this module must never raise (it runs at CLI startup, before unshackle
    installs Rich, so a raise here prints an ugly pre-setup traceback). Instead we
    collect failures and surface them once, cleanly, when the user operates the CLI.
    """
    modules: dict[str, click.Command] = {}
    errors: list[str] = []
    for path in paths:
        try:
            modules[path.stem] = load_command(path)
        except Exception as e:
            errors.append(str(e))
    return modules, errors


MODULES, LOAD_ERRORS = load_commands(COMMANDS)


def check_load_errors() -> None:
    """Raise a single clean error if any command failed to load."""
    if LOAD_ERRORS:
        joined = "\n".join(f"  - {err}" for err in LOAD_ERRORS)
        raise click.ClickException(f"Failed to load {len(LOAD_ERRORS)} command(s):\n{joined}")


def _as_text(data: Any) -> str:
    """One streamed payload as text: daemon lines arrive as strings, other payloads as their string form."""
    if data is None:
        return ""
    return data if isinstance(data, str) else str(data)


def _format_progress(data: Any) -> str:
    """A daemon progress payload (percent/speed/eta) as one readable line."""
    if isinstance(data, dict) and data:
        return " ".join(f"{key}={value}" for key, value in data.items())
    return _as_text(data)


def _job_exit_code(status: Any) -> int | None:
    """The exit code a daemon job status carries, or None when it does not say.

    Accepts the shapes a ``status`` stream event may use: a dict with an explicit ``exit_code``,
    a dict carrying a ``status`` (or a bare ``JobStatus``/string) whose value maps to a code.
    """
    if isinstance(status, dict):
        code = status.get("exit_code")
        if code is not None:
            try:
                return int(code)
            except (TypeError, ValueError):
                pass
        status = status.get("status", status)
    name = getattr(status, "value", status)
    if isinstance(name, str):
        name = name.lower()
        if name in ("done", "succeeded", "success", "completed"):
            return 0
        if name in ("failed", "error", "failure"):
            return 1
        if name in ("cancelled", "canceled", "aborted"):
            return 130
    return None


def forward_to_daemon(daemon_url: str, argv: list[str]) -> int:
    """Submit ``argv`` to the Unshackle daemon at ``daemon_url`` and stream the job back.

    The job's stdout, stderr and progress are printed to the local console as they arrive; the
    job's exit code is returned. A daemon that cannot be reached (or a protocol failure) surfaces
    as a clean :class:`click.ClickException` rather than a raw traceback.
    """
    from unshackle.core.daemon_protocol import DaemonClient

    async def run() -> int:
        async with DaemonClient(daemon_url) as client:
            job = await client.submit(argv)
            job_id = job.get("job_id")
            if not job_id:
                raise click.ClickException(f"The daemon returned no job id for {' '.join(argv)}.")
            last_status: Any = None
            async for event in client.stream(job_id):
                event_type = event.get("type")
                data = event.get("data")
                if event_type in ("stdout", "raw"):
                    print(_as_text(data), flush=True)
                elif event_type == "stderr":
                    print(_as_text(data), file=sys.stderr, flush=True)
                elif event_type == "progress":
                    print(_format_progress(data), flush=True)
                elif event_type == "status":
                    last_status = data.get("status") if isinstance(data, dict) else data
            # The authoritative exit code lives on the job record, not on the status stream.
            try:
                info = await client.get_job(job_id)
                if info.exit_code is not None:
                    return info.exit_code
            except Exception:  # noqa: BLE001 - fall back to the streamed status when the job record is unavailable
                pass
            code = _job_exit_code(last_status)
            return code if code is not None else 0

    try:
        return asyncio.run(run())
    except click.ClickException:
        raise
    except Exception as e:
        raise click.ClickException(
            f"Could not run '{' '.join(argv)}' on the Unshackle daemon at {daemon_url}: "
            f"{type(e).__name__}: {e}"
        ) from e


class Commands(click.Group):
    """Lazy-loaded command group of project commands."""

    def list_commands(self, ctx: click.Context) -> list[str]:
        """Returns a list of command names from the command filenames."""
        check_load_errors()
        return [x.stem.replace("_", "-") for x in COMMANDS]

    def get_command(self, ctx: click.Context, name: str) -> click.Command | None:
        """Load the command code and return the main click command function."""
        check_load_errors()
        module = MODULES.get(name) or MODULES.get(name.replace("-", "_"))
        if not module:
            raise click.ClickException(f"Unable to find command by the name '{name}'")

        cmd = module.cli if hasattr(module, "cli") else module
        cmd.name = name
        return cmd

    def invoke(self, ctx: click.Context) -> Any:
        """Dispatch the group, honouring the base ``--daemon`` option.

        Without ``--daemon`` execution is unchanged (local). With it, a subcommand that opts out by
        setting ``daemon_local = True`` runs locally and is handed the daemon address through
        ``ctx.obj`` (it delegates to the daemon itself, as ``mcp`` does); every other subcommand is
        forwarded whole to the daemon, with its output streamed back in real time.
        """
        daemon = ctx.params.get("daemon")
        if not daemon:
            return super().invoke(ctx)

        args = [*ctx._protected_args, *ctx.args]
        if not args:
            # No subcommand given: a plain group run (the group callback only).
            return super().invoke(ctx)

        cmd_name, cmd, sub_args = self.resolve_command(ctx, args)
        ctx.invoked_subcommand = cmd_name

        if cmd is not None and getattr(cmd, "daemon_local", False):
            # This command delegates to the daemon itself: run it locally, passing the address on.
            ctx.obj = daemon
            return super().invoke(ctx)

        # Generic forwarding: run the group callback, then send the whole command to the daemon.
        ctx.invoke(self.callback, **ctx.params)
        exit_code = forward_to_daemon(daemon, [cmd_name, *sub_args])
        ctx.exit(exit_code)
        return exit_code  # unreachable: ctx.exit raises click.exceptions.Exit


# Hide direct access to commands from quick import form, they shouldn't be accessed directly
__all__ = ("Commands",)

"""Unit tests for the FFmpeg batch-file command wrapping (core mux fix).

cmd.exe reads a batch file one line at a time and truncates lines longer than ~8191
characters, so a single-line mux command for a title with many tracks is cut off mid-command
(FFmpeg then exits without writing the output). ``_wrap_bat_command`` splits the command
across lines under that limit, joined by ``^`` (cmd's line continuation), so cmd reassembles
the original command. The fix is generic — every service benefits, no per-service special case.
"""

import subprocess
import sys

import pytest

from unshackle.core.tracks.tracks import _wrap_bat_command


@pytest.mark.unit
def test_wrap_bat_command_keeps_every_line_under_the_batch_limit() -> None:
    """A command far longer than the ~8191-char batch line limit wraps into short lines."""
    # A title with many subtitle tracks: each input/map/metadata arg repeats, as ATVP's 258
    # subtitles do, pushing the single-line command well past cmd's batch line limit.
    full_command = ["ffmpeg", "-nostdin", "-y"]
    for i in range(250):
        full_command += [
            "-i",
            f"C:\\temp\\Subtitle_{i}_en.vtt",
            "-map",
            f"{i}:s?",
            "-metadata:s:s:%d" % i,
            "language=en",
        ]
    full_command += ["-c", "copy", "-f", "matroska", "C:\\temp\\output.muxed.mkv"]

    # The single-line command would blow past cmd's ~8191-char batch line limit.
    assert len(subprocess.list2cmdline(full_command)) > 8191

    wrapped = _wrap_bat_command(full_command)
    lines = wrapped.split("\r\n")
    # Every physical line stays under the limit (default max_line=8000), and it actually wrapped.
    assert all(len(line) < 8191 for line in lines)
    assert len(lines) > 1


@pytest.mark.unit
def test_wrap_bat_command_preserves_the_original_command() -> None:
    """Joining the wrapped lines back (dropping the ^ continuations) reproduces the command."""
    full_command = [
        "ffmpeg",
        "-i",
        "in.mp4",
        "-metadata",
        "title=Snoopy Presents: 12 Days of Snoopy",
        "-c",
        "copy",
        "-f",
        "matroska",
        "out.muxed.mkv",
    ]
    wrapped = _wrap_bat_command(full_command, max_line=40)  # force short lines

    # Drop the ^ line continuations to recover the single-line command.
    rejoined = wrapped.replace(" ^\r\n", " ")
    assert rejoined == subprocess.list2cmdline(full_command)


@pytest.mark.unit
@pytest.mark.skipif(sys.platform != "win32", reason="cmd.exe batch continuation is Windows-only")
def test_wrap_bat_command_survives_cmd_line_continuation(tmp_path) -> None:
    """Run through cmd.exe, the ^-continued lines reassemble into the original command."""
    full_command = ["echo"] + [f"arg{i}" for i in range(300)] + ["END"]
    wrapped = _wrap_bat_command(full_command, max_line=100)
    bat = tmp_path / "mux_probe.bat"
    bat.write_text("@echo off\r\nchcp 65001 >nul\r\n" + wrapped + "\r\n", encoding="utf-8")

    result = subprocess.run(["cmd", "/c", str(bat)], capture_output=True, text=True)
    # cmd reassembled the continued lines: echo printed every arg + END, none truncated.
    assert result.stdout.split() == full_command[1:]
    assert all(len(line) < 8191 for line in wrapped.split("\r\n"))
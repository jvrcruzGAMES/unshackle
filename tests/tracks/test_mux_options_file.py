"""Tracks.mux with text that FFmpeg could read as an option instead of a value."""

from __future__ import annotations

import json
import logging
import subprocess
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from unshackle.commands.dl import dl
from unshackle.core import binaries
from unshackle.core.config import config
from unshackle.core.titles import Movie
from unshackle.core.tracks import Attachment, Subtitle, Tracks
from unshackle.core.utils.tags import apply_tags


@pytest.fixture(autouse=True)
def temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "temp"
    folder.mkdir()
    monkeypatch.setattr(config.directories, "temp", folder)
    return folder


def make_tracks(folder: Path, **attachment: str) -> Tracks:
    subtitle = Subtitle(url="https://x.example/s", language="en", codec=Subtitle.Codec.SubRip, id_="s")
    subtitle.path = folder / "s.srt"
    subtitle.path.write_text("1\n00:00:01,000 --> 00:00:02,000\nhello\n", "utf8")
    cover = folder / "cover.png"
    cover.write_bytes(b"\x89PNG\r\n\x1a\n")
    return Tracks([subtitle]) + Attachment(cover, **attachment)


def read_back(output: Path) -> list[str]:
    """The title of a muxed file and the name of its subtitle track, read back with ffprobe."""
    probe = subprocess.run(
        [str(binaries.FFProbe), "-v", "error", "-show_format", "-show_streams", "-of", "json", str(output)],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    data = json.loads(probe.stdout)
    [subtitle] = [s for s in data["streams"] if s["codec_type"] == "subtitle"]
    return [data["format"]["tags"]["title"], subtitle["tags"]["title"]]


def test_text_with_a_leading_at_is_passed_as_a_metadata_value(temp: Path, mux_args: Callable[..., list[str]]) -> None:
    command = mux_args(make_tracks(temp), title="@nofile é")

    # FFmpeg has no options-file mechanism, so @text stays an ordinary metadata value.
    assert command[command.index("-metadata") + 1] == "title=@nofile é"


def test_other_text_keeps_the_plain_command_line(temp: Path, mux_args: Callable[..., list[str]]) -> None:
    command = mux_args(make_tracks(temp, description="a @ b"), title="A @title")

    assert command[:3] == ["ffmpeg", "-nostdin", "-y"]
    assert command[command.index("-metadata") + 1] == "title=A @title"


def test_a_relative_output_with_a_leading_at_reaches_the_tools_as_a_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    commands: list[list[Any]] = []

    def fake_run(args: list[Any], **_: Any) -> subprocess.CompletedProcess[str]:
        commands.append(args)
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(binaries, "MKVToolNix", Path("mkvmerge"))
    monkeypatch.setattr(binaries, "Mkvpropedit", Path("mkvpropedit"))
    command = dl.__new__(dl)
    command.log = logging.getLogger("dl")
    movie = Movie(id_="movie-0001", service=type("EXAMPLE", (), {}), name="@Movie", year=2024)
    media_info: Any = SimpleNamespace(general_tracks=[SimpleNamespace(duration=600_000)])

    (tmp_path / "@Show").mkdir()

    command.write_sample(Path("@Movie.mkv"), movie, media_info)
    command.write_sample(Path("@Show/@Movie.mkv"), movie, media_info)
    apply_tags(Path("@Movie.mkv"), {"TMDB": "1"})

    commands = [[str(arg) for arg in args] for args in commands]
    assert not [arg for args in commands for arg in args if arg.startswith("@")]
    assert commands[0][-1] == commands[2][1] == str(tmp_path / "@Movie.mkv")
    assert Path(commands[1][3]).parent == tmp_path / "@Show" / "Sample"


option_forms = pytest.mark.parametrize(
    ("text", "written"),
    [
        # FFmpeg has no options-file mechanism: option-shaped text stays an ordinary value,
        # passed verbatim as part of the option, so the written form equals the text.
        ("--gui-mode", "--gui-mode"),
        ("-q", "-q"),
        ("--help", "--help"),
        ("-?", "-?"),
        ("-2", "-2"),
        ("---", "---"),
        ("--gui-mode a", "--gui-mode a"),
        (" --gui-mode", " --gui-mode"),
    ],
)


@option_forms
def test_a_value_cannot_be_an_option(temp: Path, mux_args: Callable[..., list[str]], text: str, written: str) -> None:
    command = mux_args(make_tracks(temp, name=text, mime_type=text, description=text), title=text)

    # FFmpeg takes the value as part of the option, so option-shaped text stays a value.
    assert command[command.index("-metadata") + 1] == f"title={written}"


@pytest.mark.skipif(not binaries.FFMPEG, reason="needs FFmpeg")
@option_forms
def test_ffmpeg_writes_a_value_with_the_form_of_an_option(temp: Path, text: str, written: str) -> None:
    tracks = make_tracks(temp, name=text, mime_type=text, description=text)

    output, returncode, errors = tracks.mux(text, delete=False)

    assert (returncode, errors) == (0, [])
    # The FFmpeg mux drops attachments (Matroska attachments need mkvmerge), so only the
    # title and the subtitle track name come back.
    assert read_back(output) == [written, "English"]


@pytest.mark.skipif(not binaries.FFMPEG, reason="needs FFmpeg")
def test_ffmpeg_writes_the_text_as_it_is(temp: Path) -> None:
    tracks = make_tracks(temp, name="@name", mime_type="@type/x", description="@description")

    output, returncode, errors = tracks.mux("@nofile é", delete=False)

    assert (returncode, errors) == (0, [])
    assert read_back(output) == ["@nofile é", "English"]
    assert not list(temp.glob("*.json"))

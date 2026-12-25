import pytest

from unshackle.core import binaries
from unshackle.core.tracks import Audio, Tracks, Video


def make_video(track_id: str, **data) -> Video:
    video = Video(
        id_=track_id,
        url=f"https://example.test/{track_id}.m3u8",
        language="zh",
        codec=Video.Codec.AVC,
        range_=Video.Range.SDR,
        width=1920,
        height=1080,
        bitrate=5_000_000,
    )
    video.data.update(data)
    return video


def downloaded(video: Video, tmp_path) -> Video:
    video.path = tmp_path / "v.ts"
    video.path.write_bytes(b"\x00" * 16)
    return video


def mux_until_ffmpeg_check(tracks: Tracks) -> None:
    # the embedded-audio metadata pass runs before the FFmpeg lookup, so a missing
    # binary stops the mux right after the state under test has been written
    with pytest.raises(RuntimeError, match="FFmpeg"):
        tracks.mux("Test Title")


def test_service_declaration_is_preserved(monkeypatch):
    monkeypatch.setattr(binaries, "FFMPEG", None)
    declared = make_video("v1", audio_language="th", audio_language_name="Thai [Original]")
    undeclared = make_video("v2")
    tracks = Tracks([declared, undeclared])

    mux_until_ffmpeg_check(tracks)

    assert declared.data["audio_language"] == "th"
    assert declared.data["audio_language_name"] == "Thai [Original]"
    assert not declared.needs_repack
    assert undeclared.data["audio_language"] == "zh"


def stream_metadata(args: list[str]) -> dict[str, list[str]]:
    """The ``-metadata:s:<type>:<n>`` values of each stream type, in command order."""
    meta: dict[str, list[str]] = {}
    for i, arg in enumerate(args):
        if arg.startswith("-metadata:s:") and i + 1 < len(args):
            meta.setdefault(arg.split(":")[2], []).append(args[i + 1])
    return meta


def test_embedded_audio_without_a_name_gets_the_language_name(tmp_path, mux_args):
    args = mux_args(Tracks(downloaded(make_video("v1", audio_language="pt-BR"), tmp_path)))
    assert "language=pt-BR" in stream_metadata(args)["a"]
    assert "title=Portuguese" in stream_metadata(args)["a"]


def test_embedded_audio_options_use_the_file_track_ids(tmp_path, mux_args):
    video = make_video("v1", audio_language="ko", audio_language_name="Korean")
    # is_original_lang is a Track attribute, not a data entry: make_video puts its kwargs
    # into video.data, so the flag must be set on the attribute the mux reads.
    video.is_original_lang = True
    args = mux_args(Tracks(downloaded(video, tmp_path)))
    meta = stream_metadata(args)
    assert "language=ko" in meta["a"] and "title=Korean" in meta["a"]
    assert "language=zh" in meta["v"]
    # The video is the first track, so it is the default; its embedded audio carries the
    # original flag because the video track is the original language.
    dispositions = [args[i + 1] for i, arg in enumerate(args) if arg.startswith("-disposition:")]
    assert "default" in dispositions and "original" in dispositions


def test_embedded_audio_options_are_left_out_when_the_file_has_no_audio(tmp_path, mux_args):
    # audio_expected=False tells the mux the output carries no audio, so it declares no embedded
    # audio and adds no audio stream metadata.
    args = mux_args(Tracks(downloaded(make_video("v1"), tmp_path)), audio_expected=False)
    assert "a" not in stream_metadata(args)


@pytest.mark.parametrize("own", [True, False])
def test_a_video_with_own_stream_only_muxes_without_its_audio(tmp_path, mux_args, own):
    args = mux_args(Tracks(downloaded(make_video("v1", audio_language="ko", own_stream_only=own), tmp_path)))
    # own_stream_only drops the video's embedded audio: no audio stream metadata either way.
    assert ("a" in stream_metadata(args)) == (not own)


@pytest.mark.parametrize("own", [True, False])
def test_an_audio_track_with_own_stream_only_muxes_without_its_video(tmp_path, mux_args, own):
    audio = Audio(url="https://example.test/a.m3u8", language="th", codec=Audio.Codec.AAC)
    audio.data["own_stream_only"] = own
    audio.path = tmp_path / "a.ts"
    audio.path.write_bytes(b"\x00" * 16)
    args = mux_args(Tracks(audio))
    # FFmpeg maps only what it asks for, so the audio input carries audio only either way.
    assert "0:a?" in args
    assert "language=th" in stream_metadata(args)["a"]

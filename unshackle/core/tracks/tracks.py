from __future__ import annotations

import codecs
import json
import logging
import math
import os
import re
import subprocess
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from functools import partial
from itertools import product
from pathlib import Path
from typing import Any

from langcodes import Language
from rich.markup import escape
from rich.progress import Progress, SpinnerColumn, TaskID, TextColumn, TimeRemainingColumn
from rich.table import Column, Table
from rich.tree import Tree

from unshackle.core import binaries
from unshackle.core.config import config
from unshackle.core.console import GradientPulseBarColumn, console
from unshackle.core.constants import AnyTrack, TrackT
from unshackle.core.drm.verify import children, has_second_view, read_top_level_box
from unshackle.core.events import events
from unshackle.core.tracks.attachment import Attachment
from unshackle.core.tracks.audio import Audio
from unshackle.core.tracks.chapters import Chapter, Chapters
from unshackle.core.tracks.subtitle import Subtitle
from unshackle.core.tracks.track import (
    Track,
    has_mp4_only_audio_entry,
    prepare_for_mp4box,
)
from unshackle.core.tracks.video import HDR10_RANGES, HYBRID_BASE_RANGES, Video, same_frame_rate
from unshackle.core.utilities import (
    FPS,
    is_close_match,
    log_event,
    matching_languages,
    original_tag,
    sanitize_filename,
    standard_resolution,
    valid_language,
)
from unshackle.core.utils.collections import as_list, flatten
from unshackle.core.utils.subprocess import run_step

MP4BOX_PROGRESS = re.compile(r"\((\d{1,3})/100\)")
MP4BOX_OPEN_FAILED = re.compile(r"error while opening|Error opening file|Invalid IsoMedia File", re.I)


def quality_heights(video: Video) -> set[int]:
    """Every ``-q`` height that selects a track: its height, the height from a 16:9 width, its standard resolution."""
    width_height = int(video.width * 9 / 16) if video.width else None
    return {r for r in (video.height, width_height, standard_resolution(video.width, video.height)) if r}


def at_resolution(video: Video, res: int) -> bool:
    """Whether ``-q res`` selects a track; a padded encode matches by its standard resolution."""
    return video.height == res or res in quality_heights(video)


def video_rank(video: Video) -> tuple[int, bool, float, int]:
    """The quality key of a video, highest first when sorted in reverse: standard resolution, 2D, bitrate, height."""
    return (
        standard_resolution(video.width, video.height) or 0,
        not video.stereo,
        float(video.bitrate or 0.0),
        video.height or 0,
    )


def pick_video(candidates: list[Video], worst: bool) -> Video | None:
    """The best candidate by ``video_rank``, or with ``worst`` the lowest bitrate of the lowest resolution.

    ``worst`` prefers 2D and counts a track with no bitrate or no size as the highest. A full tie goes to the
    earlier track, or with ``worst`` to the later one.
    """
    if worst:
        return min(
            reversed(candidates),
            key=lambda v: (v.stereo, standard_resolution(v.width, v.height) or math.inf, v.bitrate or math.inf),
            default=None,
        )
    return max(candidates, key=video_rank, default=None)


def video_language_groups(videos: list[Video], requests: list[str] | None, exact: bool) -> list[set[str] | None]:
    """The tag sets to pick one video from each: one per request, or one per tag when ``requests`` is None.

    A request that matches several regional tags (en-AU, en-GB) is one set, so it gives one video. With no
    requests, the whole pool is one group, given as None.
    """
    if requests is None:
        return [{tag} for tag in dict.fromkeys(str(v.language) for v in videos)]
    tags = [v.language for v in videos]
    return [matching_languages(request, tags, exact) for request in requests] or [None]


def select_videos(
    pool: list[Video],
    qualities: Sequence[int],
    ranges: Sequence[Video.Range],
    codecs: Sequence[Video.Codec],
    requests: list[str] | None,
    exact: bool,
    worst: bool,
) -> list[Video]:
    """One ``pick_video`` pick for each quality, range, codec and language group of the pool, without repeats.

    An empty quality, range or codec list puts no limit on that field. The groups come from ``video_language_groups``.
    """
    selected: list[Video] = []
    for res, range_, codec, group in product(
        qualities or (None,), ranges or (None,), codecs or (None,), video_language_groups(pool, requests, exact)
    ):
        match = pick_video(
            [
                v
                for v in pool
                if (not res or at_resolution(v, res))
                and (not range_ or v.range == range_)
                and (not codec or v.codec == codec)
                and (group is None or str(v.language) in group)
            ],
            worst,
        )
        if match and match not in selected:
            selected.append(match)
    return selected


def mkv_video_codec_id(path: Path) -> str | None:
    """The CodecID of the first video track in a Matroska file, read from its raw bytes.

    ffprobe does not report the Matroska CodecID and mkvmerge may not be installed, so the
    CodecID elements (ID 0x86) are scanned for: each is a 1-byte length and an ASCII name.
    """
    data = path.read_bytes()
    pos = 0
    while (pos := data.find(b"\x86", pos)) >= 0:
        size = data[pos + 1 : pos + 2]
        if size and 0x80 <= size[0] <= 0xFF:
            try:
                name = data[pos + 2 : pos + 2 + size[0] - 0x80].decode("ascii")
            except UnicodeDecodeError:
                name = ""
            if re.fullmatch(r"V_[A-Z0-9/_]+", name):
                return name
        pos += 2
    return None


def remux_vvc(source: Path) -> Path:
    """Remux an H.266 file to a temp Matroska file with FFmpeg before the main mux.

    FFmpeg before 8.0 writes a codec ID for VVC in Matroska that no player decodes, and it
    exits 0 anyway, so the codec ID FFmpeg wrote is checked: it must be V_MPEGI/ISO/VVC.
    """
    if not binaries.FFMPEG:
        raise OSError('FFmpeg executable "ffmpeg" was not found but is required to mux H.266.')
    output = config.directories.temp / f"vvcmux_{source.stem}_{os.getpid()}_{threading.get_ident()}.mkv"
    cmd: list[str | Path] = [binaries.FFMPEG, "-nostdin", "-y", "-i", source, "-map", "0:v", "-map", "0:a?"]
    cmd += ["-map_metadata", "-1", "-fflags", "+bitexact", "-c", "copy", output]
    run_step(
        cmd,
        status="Remuxing H.266 to Matroska...",
        output=output,
        label="ffmpeg H.266 remux",
    )
    codec = mkv_video_codec_id(output)
    if codec != "V_MPEGI/ISO/VVC":
        output.unlink(missing_ok=True)
        raise RuntimeError(f"FFmpeg wrote H.266 as {codec}, muxing H.266 needs FFmpeg 8.0 or later")
    return output


MP4_AUDIO_GROUP = 1
MP4_SUBTITLE_GROUP = 3
MP4_UNSUPPORTED_SUBTITLES = (".ass", ".ssa")


def mp4_track_count(moov: bytes | None) -> int:
    """How many tracks ``MP4Box -add`` takes from a file: each ``trak`` of its moov, or 1 for a file with none."""
    return sum(1 for kind, _, _ in children(moov or b"", 8) if kind == b"trak") or 1


MKV_COLOUR_TO_FFMPEG = {
    "--colour-primaries": "-color_primaries",
    "--colour-transfer-characteristics": "-color_trc",
    "--colour-matrix-coefficients": "-colorspace",
}

CICP_TO_FFMPEG_COLOUR = {
    "-color_primaries": {1: "bt709", 9: "bt2020"},
    "-color_trc": {1: "bt709", 16: "pq", 18: "hlg"},
    "-colorspace": {1: "bt709", 9: "bt2020nc"},
}


def ffmpeg_colour_args(mkv_args: list[str]) -> list[str]:
    """Translate mkvmerge's ``--colour-*`` args into FFmpeg's ``-color_*`` output options.

    mkvmerge takes CICP numbers prefixed with a track id; FFmpeg takes named values applied to the
    output video. Mastering-display and light-level metadata have no FFmpeg CLI equivalent and are
    dropped, so HDR10 keeps its primaries/transfer/matrix but loses the ST 2086 mastering tags.
    """
    out: list[str] = []
    for i in range(0, len(mkv_args) - 1, 2):
        flag, value = mkv_args[i], mkv_args[i + 1]
        ffmpeg_flag = MKV_COLOUR_TO_FFMPEG.get(flag)
        if ffmpeg_flag is None:
            continue
        code = value.split(":", 1)[-1]
        if not code.isdigit():
            continue
        name = CICP_TO_FFMPEG_COLOUR.get(ffmpeg_flag, {}).get(int(code))
        if name:
            out.extend([ffmpeg_flag, name])
    return out


def _wrap_bat_command(full_command: list[str], max_line: int = 8000) -> str:
    """The FFmpeg command for a cmd.exe batch file, wrapped under the batch line limit.

    cmd.exe reads a batch file one line at a time and truncates lines longer than ~8191
    characters, so a single-line mux command for a title with many tracks is cut off mid-
    command. Split the command at argument boundaries into lines under ``max_line`` chars
    and join them with ``^`` (cmd's line continuation): cmd reassembles the lines into the
    original command. Each argument is quoted as :func:`subprocess.list2cmdline` would, so
    spaces inside an argument (e.g. a track title) survive the wrap.
    """
    lines: list[str] = []
    current = ""
    for arg in full_command:
        part = subprocess.list2cmdline([arg])
        if current and len(current) + 1 + len(part) > max_line:
            lines.append(current)
            current = part
        else:
            current = f"{current} {part}" if current else part
    if current:
        lines.append(current)
    return " ^\r\n".join(lines)


def _chunked_ffmpeg_commands(
    cl: list[str],
    va_inputs: list[str],
    va_maps: list[str],
    va_meta: list[str],
    va_input_count: int,
    subtitle_groups: list[tuple[list[str], list[str], list[str]]],
    chapters_path: Path | None,
    set_title: bool,
    title: str,
    sample_duration: float | None,
    output_path: Path,
    max_chars: int = 30000,
) -> tuple[list[list[str]], list[Path]]:
    """Split a long FFmpeg mux command into chained invocations under ``max_chars``.

    Windows' CreateProcess caps a command line at 32767 characters, so a title with many
    subtitle tracks can push the single mux command past that (the process fails to start with
    "O sistema não pode executar o programa especificado"). Split the subtitle groups into
    chunks and emit one FFmpeg command per chunk: the first chunk muxes video+audio+chapters
    plus the first batch of subtitles into a temporary intermediate, and each later chunk
    remuxes the previous intermediate with ``-c copy`` and adds the next batch of subtitle
    inputs. The last chunk writes to ``output_path``; earlier chunks write to temporary
    intermediates the caller deletes once the mux completes.

    Each subtitle group is ``(input_args, map_args, stream_meta_args)``. The map args are
    regenerated per chunk because a chunk's input numbering differs from the single-command
    layout (the previous intermediate is input 0 and the chunk's subtitle inputs follow it);
    the stream-meta args carry each subtitle's global output index and are reused as-is, so a
    subtitle keeps its language/title/disposition no matter which chunk adds it.

    Returns ``(commands, intermediates)``: ``commands[i]`` writes to ``intermediates[i]`` for
    every command but the last, which writes to ``output_path``. Run the commands in order.
    """
    commands: list[list[str]] = []
    intermediates: list[Path] = []

    def build_command(
        groups: list[tuple[list[str], list[str], list[str]]],
        prev_output: Path | None,
        out: Path,
        is_first: bool,
    ) -> list[str]:
        cmd = list(cl)
        # Inputs: the first chunk carries video+audio (and chapters) as new inputs; later chunks
        # read them from the previous intermediate and only add the chunk's subtitle inputs.
        if is_first:
            cmd += va_inputs
            for g_inputs, _g_maps, _g_meta in groups:
                cmd += g_inputs
            if chapters_path is not None:
                cmd += ["-f", "ffmetadata", "-i", str(chapters_path)]
            # Maps: video+audio maps, then one -map per subtitle. The subtitle inputs follow the
            # video+audio inputs, so they start at input index va_input_count.
            cmd += va_maps
            input_idx = va_input_count
            for _ in groups:
                cmd += ["-map", f"{input_idx}:s?"]
                input_idx += 1
        else:
            cmd += ["-i", str(prev_output)]
            for g_inputs, _g_maps, _g_meta in groups:
                cmd += g_inputs
            # Map every stream of the previous intermediate, then the chunk's new subtitles.
            cmd += ["-map", "0"]
            input_idx = 1
            for _ in groups:
                cmd += ["-map", f"{input_idx}:s?"]
                input_idx += 1
        # Output options shared by every chunk.
        cmd += ["-c", "copy", "-f", "matroska"]
        if chapters_path is not None:
            # First chunk: chapters are a separate ffmetadata input. Later chunks: chapters ride
            # in the previous intermediate (input 0).
            cmd += ["-map_chapters", str(va_input_count + len(groups)) if is_first else "0"]
        if set_title:
            cmd += ["-metadata", f"title={title}"]
        if is_first:
            cmd += va_meta
        for _g_inputs, _g_maps, g_meta in groups:
            cmd += g_meta
        if sample_duration is not None:
            cmd += ["-ss", "0", "-t", f"{sample_duration:.3f}"]
        cmd += [str(out)]
        return cmd

    # Pack subtitle groups into chunks: greedily add groups while the chunk command stays under
    # max_chars. A chunk always gets at least one group, so even one huge group still emits.
    chunks: list[list[tuple[list[str], list[str], list[str]]]] = []
    remaining = list(subtitle_groups)
    is_first = True
    while remaining or not chunks:
        packed: list[tuple[list[str], list[str], list[str]]] = []
        while remaining:
            candidate = [*packed, remaining[0]]
            probe = build_command(candidate, None if is_first else output_path, output_path, is_first)
            if packed and len(subprocess.list2cmdline(probe)) > max_chars:
                break
            packed = candidate
            remaining.pop(0)
        chunks.append(packed)
        is_first = False

    # Assign real output paths: every chunk but the last writes to a temporary intermediate next
    # to the final output; the caller deletes them once the mux completes.
    last = len(chunks) - 1
    for i, chunk in enumerate(chunks):
        if i < last:
            out = output_path.with_name(f"{output_path.stem}.chunk{i}.mkv")
            intermediates.append(out)
        else:
            out = output_path
        commands.append(build_command(chunk, intermediates[i - 1] if i > 0 else None, out, i == 0))
    return commands, intermediates


class Tracks:
    """
    Video, Audio, Subtitle, Chapter, and Attachment Track Store.
    It provides convenience functions for listing, sorting, and selecting tracks.
    """

    TRACK_ORDER_MAP = {Video: 0, Audio: 1, Subtitle: 2, Chapter: 3, Attachment: 4}

    def __init__(
        self,
        *args: Tracks | Sequence[AnyTrack | Chapter | Chapters | Attachment] | Track | Chapter | Chapters | Attachment,
        manifest_url: str | None = None,
    ) -> None:
        self.videos: list[Video] = []
        self.audio: list[Audio] = []
        self.subtitles: list[Subtitle] = []
        self.chapters = Chapters()
        self.attachments: list[Attachment] = []
        self.manifest_url: str | None = manifest_url

        if args:
            self.add(args)

    def __iter__(self) -> Iterator[AnyTrack]:
        return iter(as_list(self.videos, self.audio, self.subtitles))

    def __len__(self) -> int:
        return len(self.videos) + len(self.audio) + len(self.subtitles)

    def __add__(
        self,
        other: Tracks | Sequence[AnyTrack | Chapter | Chapters | Attachment] | Track | Chapter | Chapters | Attachment,
    ) -> Tracks:
        self.add(other)
        return self

    def __repr__(self) -> str:
        return "{name}({items})".format(
            name=self.__class__.__name__, items=", ".join([f"{k}={repr(v)}" for k, v in self.__dict__.items()])
        )

    def __str__(self) -> str:
        rep: dict[type, list[str]] = {Video: [], Audio: [], Subtitle: [], Chapter: [], Attachment: []}
        tracks = [*list(self), *self.chapters]

        for track in sorted(tracks, key=lambda t: self.TRACK_ORDER_MAP[type(t)]):
            if not rep[type(track)]:
                count = sum(type(x) is type(track) for x in tracks)
                rep[type(track)].append(
                    "{count} {type} Track{plural}{colon}".format(
                        count=count,
                        type=track.__class__.__name__,
                        plural="s" if count != 1 else "",
                        colon=":" if count > 0 else "",
                    )
                )
            rep[type(track)].append(str(track))

        return "\n".join(
            "\n".join([lines[0]] + [f"├─ {x}" for x in lines[1:-1]] + [f"└─ {lines[-1]}"])
            for lines in rep.values()
            if lines
        )

    def tree(self, add_progress: bool = False, music: bool = False) -> tuple[Tree, list[Callable[..., None]]]:
        """The track listing; ``music`` shows the bit depth and sample rate of each audio track."""
        all_tracks = [*list(self), *self.chapters, *self.attachments]

        progress_callables = []

        tree = Tree("", hide_root=True)
        for track_type in self.TRACK_ORDER_MAP:
            tracks = list(x for x in all_tracks if isinstance(x, track_type))
            if tracks:
                num_tracks = len(tracks)
                track_type_plural = track_type.__name__ + ("s" if track_type != Audio and num_tracks != 1 else "")
                tracks_tree = tree.add(f"[repr.number]{num_tracks}[/] {track_type_plural}")
                for track in tracks:
                    text = track.line(resolution=True) if music and isinstance(track, Audio) else str(track)
                    label = escape(text[6:])
                    if add_progress and track_type not in (Chapter, Attachment):
                        progress = Progress(
                            SpinnerColumn(finished_text=""),
                            GradientPulseBarColumn(),
                            "•",
                            TimeRemainingColumn(compact=True, elapsed_when_finished=True),
                            "•",
                            TextColumn(
                                "[progress.data.speed]{task.fields[downloaded]}", table_column=Column(min_width=11)
                            ),
                            console=console,
                            speed_estimate_period=10,
                        )
                        task = progress.add_task("", downloaded="-")
                        state = {"total": 100.0}

                        def update_track_progress(
                            task_id: TaskID = task,
                            _state: dict[str, float] = state,
                            _progress: Progress = progress,
                            **kwargs: Any,
                        ) -> None:
                            """
                            Make sure that terminal status states render as a fully completed bar.

                            Some downloaders can report completed slightly below total
                            before emitting the final "Downloaded" state.
                            """
                            if "total" in kwargs:
                                if kwargs["total"] is None:
                                    # Progress.update() ignores total=None; an un-started task pulses
                                    del kwargs["total"]
                                    _progress.reset(task_id, start=False)
                                else:
                                    _state["total"] = kwargs["total"]
                                    _progress.start_task(task_id)

                            downloaded_state = kwargs.get("downloaded")
                            if downloaded_state in {"Downloaded", "Decrypted", "[yellow]SKIPPED"}:
                                kwargs["completed"] = _state["total"]
                                kwargs["total"] = _state["total"]
                                _progress.start_task(task_id)
                            _progress.update(task_id=task_id, **kwargs)

                        progress_callables.append(update_track_progress)
                        track_table = Table.grid()
                        track_table.add_row(label, style="text2")
                        track_table.add_row(progress)
                        tracks_tree.add(track_table)
                    else:
                        tracks_tree.add(label, style="text2")

            # Show Closed Captions right after Subtitles (even if no subtitle tracks exist)
            if track_type is Subtitle:
                seen_cc: set[str] = set()
                unique_cc: list[str] = []
                for video in (x for x in all_tracks if isinstance(x, Video)):
                    for cc in getattr(video, "closed_captions", []):
                        lang = cc.get("language", "und")
                        name = cc.get("name", "")
                        instream_id = cc.get("instream_id", "")
                        key = f"{lang}|{instream_id}"
                        if key in seen_cc:
                            continue
                        seen_cc.add(key)
                        parts = [f"[CC] | {lang}"]
                        if name:
                            parts.append(name)
                        if instream_id:
                            parts.append(instream_id)
                        unique_cc.append(" | ".join(parts))
                if unique_cc:
                    cc_tree = tree.add(
                        f"[repr.number]{len(unique_cc)}[/] Closed Caption{'s' if len(unique_cc) != 1 else ''}"
                    )
                    for cc_str in unique_cc:
                        cc_tree.add(cc_str, style="text2")

        return tree, progress_callables

    def exists(self, by_id: str | None = None, by_url: str | list[str] | None = None) -> bool:
        """Examine whether a track already exists, by various methods."""
        if by_id:
            return any(x.id == by_id for x in self)
        if by_url:
            return any(x.url == by_url for x in self)
        return False

    def add(
        self,
        tracks: Tracks
        | Sequence[Tracks | Sequence[Any] | Track | Chapter | Chapters | Attachment]
        | Track
        | Chapter
        | Chapters
        | Attachment,
        warn_only: bool = False,
    ) -> None:
        """Add a provided track to its appropriate array.

        A track whose ID is already in the collection raises ValueError. With `warn_only`
        set, this method skips such a track and logs how many it skipped.
        """
        if isinstance(tracks, Tracks):
            if tracks.manifest_url and not self.manifest_url:
                self.manifest_url = tracks.manifest_url
            tracks = [*list(tracks), *tracks.chapters, *tracks.attachments]

        duplicates = 0
        for track in flatten(tracks):
            if self.exists(by_id=track.id):
                if not warn_only:
                    raise ValueError(f"Duplicate track ID {track.id}: track IDs must be unique and stable")
                duplicates += 1
                continue

            if isinstance(track, Video):
                self.videos.append(track)
            elif isinstance(track, Audio):
                self.audio.append(track)
            elif isinstance(track, Subtitle):
                self.subtitles.append(track)
            elif isinstance(track, Chapter):
                self.chapters.add(track)
            elif isinstance(track, Attachment):
                self.attachments.append(track)
            else:
                raise ValueError("Track type was not set or is invalid.")

        log = logging.getLogger("Tracks")

        if duplicates:
            log.debug(f" - Found and skipped {duplicates} duplicate tracks...")

    @staticmethod
    def signature(track: AnyTrack) -> tuple:
        """The attributes that listing and selection read. Two tracks with one signature look and select the same."""
        if isinstance(track, Video):
            return (
                Video,
                track.codec,
                track.range,
                track.stereo,
                track.width,
                track.height,
                track.fps,
                track.bitrate,
                track.name,
            )
        if isinstance(track, Audio):
            return (
                Audio,
                str(track.language),
                track.codec,
                track.channels,
                track.joc,
                track.atmos,
                track.descriptive,
                track.bitrate,
                track.bit_depth,
                track.sample_rate,
                track.name,
            )
        return type(track), str(track.language), track.codec, track.forced, track.sdh, track.cc, track.name

    def dedupe(self) -> None:
        """Drop each video, audio or subtitle track whose signature matches an earlier track."""
        seen: set[tuple] = set()
        for kind in ("videos", "audio", "subtitles"):
            kept = []
            for track in getattr(self, kind):
                key = self.signature(track)
                if key not in seen:
                    seen.add(key)
                    kept.append(track)
            setattr(self, kind, kept)

    def dedupe_subtitle_codecs(self, priority: Sequence[Subtitle.Codec]) -> None:
        """
        Drop a subtitle when the same language, flag set and name exists in a codec earlier in priority.
        A subtitle in an unlisted codec is always kept.
        """
        rank = {codec: i for i, codec in reversed(list(enumerate(priority)))}

        def variant(sub: Subtitle) -> tuple:
            signature = self.signature(sub)
            return signature[:2] + signature[3:]  # the signature without its codec

        best: dict[tuple, int] = {}
        for sub in self.subtitles:
            if sub.codec in rank:
                best[variant(sub)] = min(best.get(variant(sub), rank[sub.codec]), rank[sub.codec])
        self.subtitles = [s for s in self.subtitles if s.codec not in rank or rank[s.codec] == best[variant(s)]]

    def sort_videos(self, by_language: Sequence[str | Language] | None = None, exact_match: bool = False) -> None:
        """Sort video tracks by standard resolution, 2D before 3D, then bitrate, and optionally language.

        The standard resolution puts a 3840x1606 and a 3840x1610 crop in one 2160p group, ordered by bitrate.
        A 3D track carries two views, so its higher bitrate would otherwise rank it over the 2D one.
        """
        if not self.videos:
            return
        self.videos.sort(key=video_rank, reverse=True)
        for language in reversed(by_language or []):
            if str(language) in ("all", "best"):
                language = self._original_language(self.videos, exact_match)
            if not language:
                continue
            langs = [x.language for x in self.videos]
            wanted = matching_languages(language, langs, exact_match)
            related = matching_languages(language, langs, exact_match, every_variant=True)
            self.videos.sort(key=lambda x: str(x.language))
            self.videos.sort(key=lambda x: (str(x.language) not in related, str(x.language) not in wanted))

    def sort_audio(
        self,
        by_language: Sequence[str | Language] | None = None,
        codec_priority: Sequence[str] | None = None,
        exact_match: bool = False,
    ) -> None:
        """Sort audio tracks by bitrate, codec priority, Atmos, descriptive, and optionally language."""
        if not self.audio:
            return
        # bitrate (highest first)
        self.audio.sort(key=lambda x: float(x.bitrate or 0.0), reverse=True)
        # codec priority (listed codecs ranked in order; unlisted fall to end with bitrate order preserved)
        if codec_priority:
            rank = {str(c).upper(): i for i, c in enumerate(codec_priority)}
            default_rank = len(rank)
            self.audio.sort(key=lambda x: rank.get(x.codec.name if x.codec else "", default_rank))
        # Atmos tracks first (prioritize over higher bitrate non-Atmos)
        self.audio.sort(key=lambda x: not x.atmos)
        self.audio.sort(key=lambda x: x.descriptive)
        for language in reversed(by_language or []):
            if str(language) in ("all", "best"):
                language = self._original_language(self.audio, exact_match)
            if not language:
                continue
            langs = [x.language for x in self.audio]
            wanted = matching_languages(language, langs, exact_match)
            related = matching_languages(language, langs, exact_match, every_variant=True)
            self.audio.sort(key=lambda x: (str(x.language) not in related, str(x.language) not in wanted))

    def sort_subtitles(
        self,
        by_language: Sequence[str | Language] | None = None,
        type_priority: Sequence[str] | None = None,
        group_by: str | None = None,
        exact_match: bool = False,
    ) -> None:
        """
        Sort subtitle tracks by various track attributes to a common P2P standard.
        You may optionally give a sequence of languages to prioritise to the top.

        Section Order:
          - by_language groups prioritized to top, and ascending alphabetically
          - then rest ascending alphabetically after the prioritized groups
          (Each section ascending alphabetically, but separated)

        Type Order:
          - Forced
          - Normal
          - Hard of Hearing (SDH/CC)
          (Least to most captions expected in the subtitle)

        type_priority overrides the Type Order with an explicit ranking of "forced",
        "normal", and "sdh" (cc counts as sdh). Unlisted types fall to the end.

        group_by sets the major sort order. "type" (default) keeps every forced track together,
        then every normal, then every SDH, each block ascending by language. "language"
        groups by language instead, so Finnish sits next to Finnish SDH, with the Type
        Order applied inside each language.

        exact_match makes a by_language entry sort only its own tag. By default "en" also
        sorts "en-US" and "en-GB".
        """
        if not self.subtitles:
            return

        def by_type() -> None:
            if type_priority:
                rank = {str(t).lower(): i for i, t in enumerate(type_priority)}
                default_rank = len(rank)
                self.subtitles.sort(key=lambda x: rank.get(x.kind, default_rank))
            else:
                self.subtitles.sort(key=lambda x: x.sdh or x.cc)
                self.subtitles.sort(key=lambda x: x.forced, reverse=True)

        def by_lang() -> None:
            self.subtitles.sort(key=lambda x: str(x.language))

        # stable sorts, so the last pass is the major key
        if str(group_by or "type").lower() == "language":
            by_type()
            by_lang()
        else:
            by_lang()
            by_type()
        for language in reversed(by_language or []):
            if str(language) in ("all", "best"):
                language = self._original_language(self.subtitles, exact_match)
            if not language:
                continue
            langs = [x.language for x in self.subtitles]
            wanted = matching_languages(language, langs, exact_match)
            related = matching_languages(language, langs, exact_match, every_variant=True)
            self.subtitles.sort(key=lambda x: (str(x.language) not in related, str(x.language) not in wanted))

    def select_video(self, x: Callable[[Video], bool]) -> None:
        self.videos = list(filter(x, self.videos))

    def select_audio(self, x: Callable[[Audio], bool]) -> None:
        self.audio = list(filter(x, self.audio))

    def select_subtitles(self, x: Callable[[Subtitle], bool]) -> None:
        self.subtitles = list(filter(x, self.subtitles))

    def drop(self, ids: set[str]) -> None:
        """Remove the video, audio and subtitle tracks whose id is in ``ids``."""
        self.select_video(lambda t: str(t.id) not in ids)
        self.select_audio(lambda t: str(t.id) not in ids)
        self.select_subtitles(lambda t: str(t.id) not in ids)

    def filter(self, predicate: Callable[[AnyTrack], bool]) -> Tracks:
        """Return a new Tracks with tracks filtered by predicate, preserving metadata."""
        new_tracks = Tracks(manifest_url=self.manifest_url)
        new_tracks.videos = [t for t in self.videos if predicate(t)]
        new_tracks.audio = [t for t in self.audio if predicate(t)]
        new_tracks.subtitles = [t for t in self.subtitles if predicate(t)]
        new_tracks.chapters = self.chapters
        new_tracks.attachments = list(self.attachments)
        return new_tracks

    @staticmethod
    def merge_video_selections(*groups: list[Video]) -> list[Video]:
        """Concatenate video selections, dropping duplicates (by track id, order-preserving).

        A caller can choose a DV track as both the hybrid ingredient (lowest) and an
        explicit deliverable. Without dedup, unshackle would mux and download the same
        track twice.
        """
        merged: list[Video] = []
        for group in groups:
            for video in group:
                if video not in merged:
                    merged.append(video)
        return merged

    @staticmethod
    def partition_hybrid_videos(
        videos: list[Video], non_hybrid_ranges: list[Video.Range], rpu_only: Sequence[Video] = ()
    ) -> tuple[list[Video], list[Video]]:
        """Split videos into hybrid-ingredient candidates and the standalone-deliverable pool.

        HDR10/HDR10+/VIVID/DV tracks are hybrid ingredients. They only enter the standalone
        pool when the user explicitly requested their range alongside HYBRID, so for
        example `-r HYBRID` muxes only the hybrid while `-r HYBRID,HDR10P` also delivers
        HDR10+. A 3D track is never an ingredient: dovi_tool does not handle a second view.
        A track in ``rpu_only`` never enters the standalone pool.
        A VIVID track to build on must be HEVC, PQ and of the frame rate of a DV track, with no HEVC
        HDR10 or HDR10+ track in the title: those always have the PQ base that the hybrid needs. Call it
        before a filter by height, or a VIVID track that another height rules out counts as a base.
        """
        ingredient_ranges = (*HYBRID_BASE_RANGES, Video.Range.DV)
        hybrid_candidates = [v for v in videos if v.range in ingredient_ranges and not v.stereo]
        hevc = (Video.Codec.HEVC, None)
        dv_rates = [v.fps for v in hybrid_candidates if v.range == Video.Range.DV] or [None]
        has_pq_base = any(v.range in HDR10_RANGES and v.codec in hevc for v in hybrid_candidates)

        def usable(v: Video) -> bool:
            if v.range != Video.Range.VIVID or v.finished_hybrid:
                return True
            if has_pq_base or v.hlg_base or v.codec not in hevc:
                return False
            return any(same_frame_rate(v.fps, rate) for rate in dv_rates)

        hybrid_candidates = [v for v in hybrid_candidates if usable(v)]
        non_hybrid = [
            v
            for v in videos
            if v not in rpu_only and (v.range not in ingredient_ranges or v.range in non_hybrid_ranges)
        ]
        return hybrid_candidates, non_hybrid

    @staticmethod
    def flag_hybrid_ingredients(hybrid_selected: list[Video], non_hybrid_selected: list[Video]) -> None:
        """Mark every hybrid ingredient, and the ingredient-only ones that the standalone mux loop skips.

        A track that the caller also selected as an explicit deliverable (same track in both
        selections) stays unflagged, and the standalone mux loop muxes it alongside the hybrid.
        A ``native_hybrid`` track is the hybrid itself, so it stays unflagged too.
        """
        for video in hybrid_selected:
            video.hybrid_ingredient = True
            if video not in non_hybrid_selected and not video.native_hybrid:
                video.hybrid_base_only = True

    def select_hybrid(
        self,
        tracks: list[Video],
        quality: list[int],
        worst: bool = False,
        generate_dv: bool = False,
        rpu_only: Sequence[Video] = (),
    ) -> Callable[[Video], bool]:
        """A filter for the hybrid ingredients of each resolution. It sets ``native_hybrid`` on every track.

        A track that already carries DV and a PQ base (DV+HDR10P, HDR10+DV, HDR10P+DV, VIVID+DV) is a finished
        hybrid, so its resolution takes that track and no base. One that carries HDR10+ comes first. The other
        resolutions get a base only when a DV track can give it an RPU, or with ``generate_dv``. Each pick follows
        ``pick_video``, and the DV track is the lowest one, the best of that height. One with the frame rate of a base
        comes first, and ``generate_dv`` takes no other one. A track in ``rpu_only`` is never the hybrid of its resolution.
        """
        natives = {}
        for res in quality:
            candidates = [v for v in tracks if v.finished_hybrid and v not in rpu_only and at_resolution(v, res)]
            if candidates:
                with_hdr10plus = [v for v in candidates if v.carries_hdr10plus]
                natives[res] = pick_video(with_hdr10plus or candidates, worst)
        for video in tracks:
            video.native_hybrid = any(video is v for v in natives.values())
        dv_tracks = [v for v in tracks if v.range == Video.Range.DV]
        if natives and not dv_tracks and not generate_dv:
            quality = []  # no DV track to take an RPU from
        else:
            quality = [res for res in quality if res not in natives]

        # Prefer HDR10+ over HDR10 as the base layer (preserves dynamic metadata).
        # Only an HEVC base qualifies, because dovi_tool injects the RPU into an HEVC stream.
        base_tracks = []
        for range_type in HYBRID_BASE_RANGES:
            base_tracks = [
                v
                for v in tracks
                if v.range == range_type
                and v.codec in (Video.Codec.HEVC, None)
                and any(at_resolution(v, res) for res in quality)
            ]
            if base_tracks:
                break

        base_selected = []
        for res in quality:
            chosen = pick_video([v for v in base_tracks if at_resolution(v, res)], worst)
            if chosen:
                base_selected.append(chosen)

        lowest_dv = None
        sources = [v for v in dv_tracks if any(same_frame_rate(v.fps, base.fps) for base in base_selected)]
        if not sources and not (generate_dv and base_selected):
            sources = dv_tracks
        if sources and (base_selected or not natives):
            lowest_height = min(v.height or 0 for v in sources)
            lowest = [v for v in sources if (v.height or 0) == lowest_height]
            lowest_dv = pick_video([v for v in lowest if v.native_hybrid] or lowest, worst=False)

        def select(x: Video) -> bool:
            if x in base_selected or x.native_hybrid:
                return True
            if lowest_dv and x is lowest_dv:
                return True
            return False

        return select

    def by_resolutions(self, resolutions: list[int], per_resolution: int = 0) -> None:
        groups: dict[tuple, list[Video]] = {}
        for video in self.videos:
            groups.setdefault((video.range, video.codec), []).append(video)

        keep: set[int] = set()
        for resolution in resolutions:
            for group in groups.values():
                matches = [x for x in group if x.height == resolution]
                if not matches:
                    matches = [x for x in group if at_resolution(x, resolution)]
                keep.update(id(x) for x in matches[: per_resolution or None])
        self.videos = [x for x in self.videos if id(x) in keep]

    @staticmethod
    def by_language(
        tracks: list[TrackT], languages: list[str], per_language: int = 0, exact_match: bool = False
    ) -> list[TrackT]:
        selected: list[TrackT] = []
        seen_ids: set[str] = set()
        for language in languages:
            wanted = matching_languages(language, [x.language for x in tracks], exact_match)
            matches = [x for x in tracks if str(x.language) in wanted]
            # Overlapping tags can still resolve to the same physical track; dedupe by id so
            # callers never get duplicate tracks.
            for track in matches[: per_language or None]:
                if track.id not in seen_ids:
                    seen_ids.add(track.id)
                    selected.append(track)
        return selected

    @staticmethod
    def _original_language(tracks: Sequence[AnyTrack], exact: bool) -> str:
        """The language "all" and "best" sort first: the original-language track's, through original_tag."""
        language = next((x.language for x in tracks if x.is_original_lang), None)
        return original_tag(language, exact) if language else ""

    @staticmethod
    def first_match_index(tracks: Sequence[AnyTrack], language: str | None) -> int | None:
        """The index of the first track that `language` asks for, matched against every track at once.

        Matching the whole list lets the RFC 4647 string preference pick en-US over en.
        """
        if not language:
            return None
        wanted = matching_languages(language, [t.language for t in tracks])
        return next((idx for idx, t in enumerate(tracks) if str(t.language) in wanted), None)

    @staticmethod
    def default_subtitle_index(
        subtitles: Sequence[Subtitle],
        language: str | None,
        types: Sequence[str],
        audio_language: Language | None = None,
    ) -> int | None:
        """The index of the first subtitle of the first type in `types` that a track has.

        `language` limits the choice to the tracks it asks for. With no `types`, or no track
        of a listed type, the first track in `language` is the answer. With no `language`, a
        forced track counts only in `audio_language`, because it adds to that audio alone.
        """
        if language:
            wanted = matching_languages(language, [t.language for t in subtitles])
            candidates = [(idx, t) for idx, t in enumerate(subtitles) if str(t.language) in wanted]
            fallback = candidates[0][0] if candidates else None
        else:
            candidates = [
                (idx, t)
                for idx, t in enumerate(subtitles)
                if not t.forced or (audio_language and is_close_match(t.language, [audio_language]))
            ]
            fallback = None
        return next((idx for kind in types for idx, t in candidates if t.kind == kind), fallback)

    @property
    def sample_base(self) -> float:
        """The earliest ``sample_start`` of the video and audio tracks, which a sample mux uses as time zero."""
        return min((t.sample_start for t in (*self.videos, *self.audio)), default=0.0)

    def muxable_subtitles(self) -> list[Subtitle]:
        """The subtitles to mux: mkvmerge and MP4Box refuse a file with no text, so one is left out with a warning."""
        kept = []
        for st in self.subtitles:
            if st.path and st.path.exists() and not st.path.read_bytes().removeprefix(codecs.BOM_UTF8).strip():
                logging.getLogger("Tracks").warning(
                    f"Subtitle {st.get_track_name() or st.language} has no text, leaving it out of the mux"
                )
            else:
                kept.append(st)
        return kept

    def _mux_mp4(
        self,
        title: str,
        delete: bool = True,
        progress: partial | None = None,
        subtitles: Sequence[Subtitle] | None = None,
        output_path: Path | None = None,
        default_subtitle: Subtitle | None = None,
        default_audio: Audio | None = None,
    ) -> tuple[Path, int, list[str]]:
        """
        Multiplex the Tracks into an MP4 Container with MP4Box.

        Only used for what Matroska cannot carry: DTS-UHD or MPEG-H audio, and stereoscopic 3D
        (MV-HEVC) video, whose second view mkvmerge drops. MP4 carries far less: it drops the
        forced, hearing-impaired and original flags, holds no attachments at all, and leaves
        out a subtitle it has no format for rather than mangling it. Losing those beats
        shipping audio no player can name or a 3D film as 2D. ``-for-test`` drops the dates and
        the GPAC version tag; ``tkhd`` restores the flags it clears on a non-MP4 input. The audio and the
        subtitles each share one alternate group, in which the mux enables only ``default_audio`` and
        ``default_subtitle``: the MP4 form of the Matroska default flag.

        Returns the same (path, returncode, errors) shape as the Matroska mux.
        """
        mp4box = getattr(binaries, "MP4Box", None)
        if not mp4box:
            raise RuntimeError("MP4Box (GPAC) not found, muxing DTS-UHD or MPEG-H audio or 3D video needs it")

        progress = progress or partial(lambda **kwargs: None)

        stereo = any(v.stereo for v in self.videos)
        cl = [str(mp4box), "-for-test"]
        sample_base = self.sample_base
        names: list[str] = []
        cleaned: list[Path] = []
        track_id = 0

        for track in [*self.videos, *self.audio, *(self.subtitles if subtitles is None else subtitles)]:
            if not track.path or not track.path.exists():
                raise ValueError(f"{track.__class__.__name__} Track must be downloaded before muxing...")
            if isinstance(track, Subtitle) and track.path.suffix.lower() in MP4_UNSUPPORTED_SUBTITLES:
                log_event(
                    "mux_mp4_subtitle_skipped",
                    level="WARNING",
                    message=f"MP4 cannot store {track.path.suffix.lstrip('.').upper()} subtitles, leaving out {track.language}",
                    context={"track_id": track.id, "language": str(track.language), "suffix": track.path.suffix},
                )
                continue
            events.emit(events.Types.TRACK_MULTIPLEX, track=track)

            candidate = config.directories.temp / f"mp4mux_{track.file_id}_{os.getpid()}_{threading.get_ident()}.mp4"
            source = prepare_for_mp4box(track.path, candidate, track.id)
            if source == candidate:
                cleaned.append(candidate)

            delay = round((track.sample_start - sample_base) * 1000) if config.sample else 0
            moov = read_top_level_box(source, b"moov")
            if isinstance(track, (Audio, Subtitle)):
                group, default = (
                    (MP4_AUDIO_GROUP, default_audio)
                    if isinstance(track, Audio)
                    else (MP4_SUBTITLE_GROUP, default_subtitle)
                )
                enable = "enable," if track is default else ""
                flags = f"{'' if moov else ':ID=-1'}:group={group}:tkhd={enable}movie,preview"
            else:
                flags = "" if moov else ":tkhd=enable,movie,preview:ID=-1"
            only = f"#{'video' if isinstance(track, Video) else 'audio'}" if track.data.get("own_stream_only") else ""
            cl.extend(
                ["-add", f"{source}{only}:lang={track.mux_language}{flags}" + (f":delay={delay}" if delay else "")]
            )
            name = "" if isinstance(track, Video) else (track.get_track_name() or "")
            if name:
                names.extend(["-name", f"{track_id + 1}={name}"])
            track_id += 1 if only else mp4_track_count(moov)

        if not track_id:
            raise ValueError("No tracks provided, at least one track must be provided.")

        cl.extend(names)

        chapters_path = None
        if self.chapters and not config.sample:
            chapters_path = config.directories.temp / config.filenames.chapters.format(
                title=sanitize_filename(title), random=f"{self.chapters.id}_{os.getpid()}_{threading.get_ident()}"
            )
            self.chapters.dump(chapters_path, fallback_name=config.chapter_fallback_name)
            cl.extend(["-chapqt" if stereo else "-chap", str(chapters_path)])

        if self.attachments:
            log_event(
                "mux_mp4_attachments_skipped",
                level="WARNING",
                message=f"MP4 cannot store attachments, leaving out {len(self.attachments)} file(s)",
                context={"count": len(self.attachments)},
            )

        if output_path is None:
            first = self.videos[0].path if self.videos else self.audio[0].path if self.audio else None
            if first is None:
                raise ValueError("No tracks provided, at least one track must be provided.")
            output_path = first.with_suffix(".muxed.mp4")
        else:
            output_path = output_path.with_suffix(".mp4")

        full_command = [*cl, "-new", str(output_path)]

        log_event(
            "mux_start",
            level="INFO",
            message=f"Muxing {len(self.videos)}V/{len(self.audio)}A/{len(self.subtitles)}S -> {output_path.name}",
            context={
                "title": title,
                "output_path": str(output_path),
                "muxer": str(mp4box),
                "command": full_command,
                "container": "mp4",
                "reason": "3D video has no Matroska mapping"
                if stereo
                else "DTS-UHD or MPEG-H audio has no Matroska CodecID",
            },
        )

        try:
            errors = []
            mux_start_time = time.monotonic()
            p = subprocess.Popen(
                full_command,
                text=True,
                encoding="utf-8",
                errors="replace",
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            assert p.stdout is not None
            for line in iter(p.stdout.readline, ""):
                line = line.strip()
                if not line:
                    continue
                percent = MP4BOX_PROGRESS.search(line)
                if percent:
                    progress(total=100, completed=int(percent.group(1)))
                elif "error" in line.lower() or "not supported" in line.lower():
                    errors.append(line)

            returncode = p.wait()
            if returncode < 2 and any(MP4BOX_OPEN_FAILED.search(line) for line in errors):
                returncode = 2
            if returncode and not output_path.exists():
                returncode = 2
            if config.sample and returncode == 0 and not stereo:
                # Clamp the split start to 0 so a sample window beginning before the first
                # kept segment cannot produce a negative (invalid) MP4Box -splitx bound.
                start = max(0.0, config.sample[0] - sample_base)
                end = config.sample[1] - sample_base
                cut_path = output_path.with_suffix(".cut.mp4")
                try:
                    run_step(
                        [mp4box, "-for-test", "-splitx", f"{start:.3f}:{end:.3f}", output_path, "-out", cut_path],
                        output=cut_path,
                        label="MP4Box sample cut",
                    )
                    os.replace(cut_path, output_path)
                except RuntimeError as e:
                    returncode = 2
                    errors.append(f"MP4Box could not cut the sample window: {e}")
            if stereo and returncode == 0 and not has_second_view(output_path):
                logging.getLogger("Tracks").warning(f"The 3D mux of {output_path.name} lost its second view")
            mux_duration_ms = round((time.monotonic() - mux_start_time) * 1000, 1)
            output_size = output_path.stat().st_size if output_path.exists() else 0

            log_event(
                "mux_failed" if returncode != 0 else "mux_complete",
                level="ERROR" if returncode != 0 else "INFO",
                message=(
                    f"MP4Box exited with code {returncode}"
                    if returncode != 0
                    else f"Muxed {output_path.name} ({output_size} bytes) in {mux_duration_ms}ms"
                ),
                context={
                    "output_path": str(output_path),
                    "output_size": output_size,
                    "duration_ms": mux_duration_ms,
                    "returncode": returncode,
                    "errors": errors,
                },
            )

            return output_path, returncode, errors
        finally:
            if chapters_path:
                chapters_path.unlink()
            for path in cleaned:
                path.unlink(missing_ok=True)
            if delete:
                for track in self:
                    track.delete()

    def mux(
        self,
        title: str,
        delete: bool = True,
        progress: partial | None = None,
        audio_expected: bool = True,
        title_language: Language | None = None,
        skip_subtitles: bool = False,
        output_path: Path | None = None,
    ) -> tuple[Path, int, list[str]]:
        """
        Multiplex all the Tracks into a Matroska Container file.

        A failed mux does not raise. mkvmerge's exit code and error lines come back alongside the
        output path, and the caller must examine them. An audio track with ``data["audio_variant"]`` gets the
        default flag only when no unmarked track can take it.

        Parameters:
            title: Set the Matroska Container file title. Usually displayed in players
                instead of the filename if set.
            delete: Delete all track files after multiplexing.
            progress: Update a rich progress bar with `completed=...`. This must be the
                progress object's update() func, pre-set with task id by functools.partial.
            audio_expected: Whether the output must have audio. unshackle uses this to
                decide if it adds embedded audio metadata.
            title_language: The title's intended language. Used to select the best video track
                for audio metadata when multiple video tracks exist.
            skip_subtitles: Skip muxing subtitle tracks into the container.
            output_path: Explicit destination for the muxed container. When None (default)
                unshackle derives the path from the first track, so callers muxing several track groups that
                share a video list must pass distinct paths to avoid clobbering each other.
        """
        if self.videos and not self.audio and audio_expected:
            video_track = None
            if title_language:
                video_track = next((v for v in self.videos if v.language == title_language), None)
                if not video_track:
                    video_track = next((v for v in self.videos if v.is_original_lang), None)

            video_track = video_track or self.videos[0]
            if video_track.language.is_valid():
                lang_code = str(video_track.language)
                for video in self.videos:
                    if video.data.get("audio_language"):
                        continue
                    video.needs_repack = True
                    video.data["audio_language"] = lang_code

        default_language = config.muxing.get("default_language") or {}
        # mux() runs after every track is downloaded, so a typo here must not discard the title
        preferred_video_lang = valid_language(default_language.get("video"))
        preferred_audio_lang = valid_language(default_language.get("audio"))
        preferred_subtitle_lang = valid_language(default_language.get("subtitle"))

        preferred_video_idx = self.first_match_index(self.videos, preferred_video_lang)
        ranked = sorted(self.audio, key=lambda at: bool(at.data.get("audio_variant")))
        preferred_audio_idx = self.first_match_index(ranked, preferred_audio_lang)
        if preferred_audio_idx is not None:
            default_audio: Audio | None = ranked[preferred_audio_idx]
        else:
            default_audio = next((at for at in ranked if at.is_original_lang), ranked[0] if ranked else None)
        default_audio_lang = default_audio.language if default_audio else None

        subtitle_types = []
        for value in as_list(config.muxing.get("default_subtitle_type") or []):
            kind = "sdh" if str(value).lower() == "cc" else str(value).lower()
            if kind in ("forced", "normal", "sdh"):
                subtitle_types.append(kind)
            else:
                logging.getLogger("Tracks").warning("%r is not a subtitle type, ignoring it", value)

        def default_flags(subtitles: Sequence[Subtitle]) -> list[bool]:
            idx = self.default_subtitle_index(subtitles, preferred_subtitle_lang, subtitle_types, default_audio_lang)
            return [
                i == idx
                if idx is not None
                else bool(st.forced and default_audio_lang and is_close_match(st.language, [default_audio_lang]))
                for i, st in enumerate(subtitles)
            ]

        subtitles = [] if skip_subtitles else self.muxable_subtitles()
        if any(v.stereo for v in self.videos) or any(
            at.path and at.path.exists() and has_mp4_only_audio_entry(at.path) for at in self.audio
        ):
            mp4_subtitles = [
                st for st in subtitles if not (st.path and st.path.suffix.lower() in MP4_UNSUPPORTED_SUBTITLES)
            ]
            return self._mux_mp4(
                title=title,
                delete=delete,
                progress=progress,
                subtitles=subtitles,
                output_path=output_path,
                default_audio=default_audio,
                default_subtitle=next(
                    (st for st, default in zip(mp4_subtitles, default_flags(mp4_subtitles), strict=True) if default),
                    None,
                ),
            )

        if not binaries.FFMPEG:
            raise RuntimeError("FFmpeg is required for muxing but was not found")

        sample_base = self.sample_base

        def probe_source_start(track) -> float:
            """The real start of a source file in seconds.

            ffprobe ``format=start_time`` for container files; WebVTT/SRT fall back to the first
            cue timestamp (ffprobe reports N/A for text subtitles); last resort the track's
            relative ``sample_start``.
            """
            path = getattr(track, "path", None)
            if path:
                try:
                    out = subprocess.run(
                        [
                            str(binaries.FFProbe),
                            "-v",
                            "error",
                            "-show_entries",
                            "format=start_time",
                            "-of",
                            "csv=p=0",
                            str(path),
                        ],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=30,
                    )
                    val = out.stdout.strip()
                    if val and val != "N/A":
                        return float(val)
                except (OSError, ValueError, subprocess.TimeoutExpired):
                    pass
                try:
                    text = path.read_text(encoding="utf-8", errors="replace")[:4096]
                    m = re.search(r"([\d:.,]+)\s*-->", text)
                    if m:
                        secs = 0.0
                        for part in m.group(1).replace(",", ".").split(":"):
                            secs = secs * 60 + float(part)
                        return secs
                except (OSError, ValueError):
                    pass
            return getattr(track, "sample_start", 0.0)

        def sample_input_args(track) -> list[str]:
            # Re-base each source so its main content starts at 0. FFmpeg's -itsoffset is an
            # input option that shifts the input timestamps; a negative offset equal to the
            # probed absolute start lands the content at 0 (output start = input start + offset).
            if not config.sample:
                return []
            shift = -probe_source_start(track)
            return ["-itsoffset", f"{shift:.3f}"] if shift else []

        def content_length() -> float:
            """The muxed content duration in seconds: the sample window, else the first probed track."""
            if config.sample:
                return config.sample[1] - config.sample[0]
            for track in (*self.videos, *self.audio):
                path = getattr(track, "path", None)
                if path and path.exists():
                    try:
                        out = subprocess.run(
                            [
                                str(binaries.FFProbe),
                                "-v",
                                "error",
                                "-show_entries",
                                "format=duration",
                                "-of",
                                "csv=p=0",
                                str(path),
                            ],
                            capture_output=True,
                            text=True,
                            encoding="utf-8",
                            errors="replace",
                            timeout=30,
                        )
                        val = out.stdout.strip()
                        if val and val != "N/A":
                            return float(val)
                    except (OSError, ValueError, subprocess.TimeoutExpired):
                        pass
            return 0.0

        # FFmpeg mux: all inputs first (-i, each preceded by its -itsoffset re-base for samples),
        # then all output options (-map, -c, -metadata, -disposition, -r, -ss/-t), then the output file.
        # FFmpeg rejects an output option placed between two inputs, so the three groups are built
        # separately and concatenated once every input is known.
        cl: list[str] = [str(binaries.FFMPEG), "-nostdin", "-y"]
        inputs: list[str] = []
        maps: list[str] = []
        cleaned: list[Path] = []
        input_index = 0
        chapter_input: int | None = None
        v_out = a_out = s_out = 0
        stream_meta: list[str] = []
        total_length = content_length()

        for i, vt in enumerate(self.videos):
            if not vt.path or not vt.path.exists():
                raise ValueError("Video Track must be downloaded before muxing...")
            events.emit(events.Types.TRACK_MULTIPLEX, track=vt)

            if preferred_video_idx is not None:
                is_default = i == preferred_video_idx
            elif title_language:
                is_default = vt.language == title_language
                if not any(v.language == title_language for v in self.videos):
                    is_default = vt.is_original_lang or i == 0
            else:
                is_default = i == 0

            source = vt.path
            if vt.codec == Video.Codec.VVC and source.suffix.lower() != ".mkv":
                source = remux_vvc(source)
                cleaned.append(source)

            # One input per video track; -itsoffset re-bases it so a sample mux starts at 0.
            inputs.extend([*sample_input_args(vt), "-i", str(source)])
            vi = input_index
            input_index += 1
            maps.extend(["-map", f"{vi}:v?"])

            # FFmpeg derives the codec config from the bitstream, so the Matroska track's
            # language and the AAC AudioSpecificConfig (channels/sample-rate) match the real
            # audio instead of mkvmerge's guess.
            stream_meta.extend(["-metadata:s:v:%d" % v_out, f"language={vt.mux_language}"])
            if is_default:
                stream_meta.extend(["-disposition:v:%d" % v_out, "default"])
            elif vt.is_original_lang:
                stream_meta.extend(["-disposition:v:%d" % v_out, "original"])
            v_out += 1

            # FPS fix (hybrid mode): -r re-times the copied video to the manifest frame rate.
            if getattr(vt, "needs_duration_fix", False) and vt.fps:
                stream_meta.extend(["-r", str(FPS.exact(vt.fps))])

            # HDR colour: mkvmerge's CICP args translate to FFmpeg's -color_* output options.
            if vt.codec == Video.Codec.VP9:
                stream_meta.extend(ffmpeg_colour_args(vt.vp9_colour_args(0)))
            elif getattr(vt, "range", None) == Video.Range.HLG:
                stream_meta.extend(["-color_trc", "hlg"])

            # Embedded audio on the video file, unless the track asked for video only.
            if not vt.data.get("own_stream_only") and vt.data.get("audio_language"):
                maps.extend(["-map", f"{vi}:a?"])
                stream_meta.extend(["-metadata:s:a:%d" % a_out, f"language={vt.data['audio_language']}"])
                stream_meta.extend(["-metadata:s:a:%d" % a_out, f"title={vt.embedded_audio_name()}"])
                if vt.is_original_lang:
                    stream_meta.extend(["-disposition:a:%d" % a_out, "original"])
                a_out += 1

        for at in self.audio:
            if not at.path or not at.path.exists():
                raise ValueError("Audio Track must be downloaded before muxing...")
            events.emit(events.Types.TRACK_MULTIPLEX, track=at)
            if preferred_audio_idx is not None:
                audio_default = at is default_audio
            else:
                audio_default = at.is_original_lang and (at is default_audio or not at.data.get("audio_variant"))

            # One input per audio track. FFmpeg copies the audio's real channel layout and sample
            # rate into the Matroska AudioSpecificConfig, fixing mkvmerge's mono/22050 guess for
            # stereo HE-AACv2 (the pt-BR bug). -map keeps every audio track for dual audio.
            inputs.extend([*sample_input_args(at), "-i", str(at.path)])
            ai = input_index
            input_index += 1
            maps.extend(["-map", f"{ai}:a?"])

            stream_meta.extend(["-metadata:s:a:%d" % a_out, f"language={at.mux_language}"])
            name = at.get_track_name()
            if name:
                stream_meta.extend(["-metadata:s:a:%d" % a_out, f"title={name}"])
            if audio_default:
                stream_meta.extend(["-disposition:a:%d" % a_out, "default"])
            elif at.is_original_lang:
                stream_meta.extend(["-disposition:a:%d" % a_out, "original"])
            elif at.descriptive:
                stream_meta.extend(["-disposition:a:%d" % a_out, "visual_impaired"])
            a_out += 1

        # Snapshot the video+audio args before subtitles are appended, so a command that
        # would overflow CreateProcess's 32767-char command-line cap can be split across
        # chained FFmpeg calls without rebuilding video/audio for every chunk. va_input_count
        # is the number of video+audio input files, i.e. the input index the first subtitle
        # gets in the single-command layout.
        va_inputs = list(inputs)
        va_maps = list(maps)
        va_meta = list(stream_meta)
        va_input_count = input_index

        # One arg group per subtitle track (inputs, maps, stream metadata). Each group keeps
        # the global output subtitle index (s_out), so groups drop into any chunk command as-is.
        subtitle_arg_groups: list[tuple[list[str], list[str], list[str]]] = []
        if subtitles:
            subtitle_defaults = default_flags(subtitles)
            for i, st in enumerate(subtitles):
                if not st.path or not st.path.exists():
                    raise ValueError("Text Track must be downloaded before muxing...")
                events.emit(events.Types.TRACK_MULTIPLEX, track=st)

                # FFmpeg copies text subtitles (SRT/ASS/WebVTT) into Matroska without
                # re-encoding. UTF-8 is FFmpeg's default, so no charset flag.
                g_inputs = [*sample_input_args(st), "-i", str(st.path)]
                si = input_index
                input_index += 1
                g_maps = ["-map", f"{si}:s?"]
                g_meta = ["-metadata:s:s:%d" % s_out, f"language={st.mux_language}"]
                name = st.get_track_name()
                if name:
                    g_meta += ["-metadata:s:s:%d" % s_out, f"title={name}"]
                if subtitle_defaults[i]:
                    g_meta += ["-disposition:s:%d" % s_out, "default"]
                elif st.forced:
                    g_meta += ["-disposition:s:%d" % s_out, "forced"]
                elif st.kind == "sdh":
                    g_meta += ["-disposition:s:%d" % s_out, "hearing_impaired"]
                elif st.is_original_lang:
                    g_meta += ["-disposition:s:%d" % s_out, "original"]
                s_out += 1
                subtitle_arg_groups.append((g_inputs, g_maps, g_meta))
                inputs.extend(g_inputs)
                maps.extend(g_maps)
                stream_meta.extend(g_meta)

        if self.chapters:
            chapters_path = config.directories.temp / config.filenames.chapters.format(
                title=sanitize_filename(title), random=f"{self.chapters.id}_{os.getpid()}_{threading.get_ident()}"
            )
            # A sample mux re-bases the tracks to the sample window, so the chapters must sit on the
            # same timeline: window() shifts them by -sample_base and keeps those inside the window,
            # the FFmpeg form of mkvmerge's --chapter-sync. ffmetadata() then writes the last chapter
            # ending at the content length. -map_chapters pulls them into the Matroska output.
            chapters = self.chapters
            if config.sample and sample_base:
                chapters = self.chapters.window(sample_base, total_length, config.chapter_fallback_name)
            chapters_path.write_text(chapters.ffmetadata(total_length), encoding="utf-8", newline="\n")
            inputs.extend(["-f", "ffmetadata", "-i", str(chapters_path)])
            chapter_input = input_index
            input_index += 1
        else:
            chapters_path = None

        if self.attachments:
            # FFmpeg's Matroska muxer has no CLI attachment option, so attachments (fonts / posters)
            # are dropped rather than failing the mux; Jellyfin can serve them separately.
            logging.getLogger("Tracks").warning(
                "FFmpeg mux drops %d attachment(s): Matroska attachments need mkvmerge", len(self.attachments)
            )

        if output_path is None:
            output_path = (
                self.videos[0].path.with_suffix(".muxed.mkv")
                if self.videos and self.videos[0].path
                else self.audio[0].path.with_suffix(".muxed.mka")
                if self.audio and self.audio[0].path
                else self.subtitles[0].path.with_suffix(".muxed.mks")
                if self.subtitles and self.subtitles[0].path
                else chapters_path.with_suffix(".muxed.mkv")
                if self.chapters and chapters_path
                else None
            )
        if not output_path:
            raise ValueError("No tracks provided, at least one track must be provided.")

        # Assemble: inputs, then output options, then the output file. FFmpeg requires every -map
        # and other output option to follow all the -i inputs, so the three groups stay separate.
        # -f matroska pins the muxer: FFmpeg does not infer it from a .mks or .mka output name.
        full_command = [
            *cl,
            *inputs,
            *maps,
            "-c",
            "copy",
            "-f",
            "matroska",
            *(["-map_chapters", str(chapter_input)] if chapter_input is not None else []),
            *(["-metadata", f"title={title}"] if config.muxing.get("set_title", True) else []),
            *stream_meta,
            *(["-ss", "0", "-t", f"{config.sample[1] - config.sample[0]:.3f}"] if config.sample else []),
            str(output_path),
        ]

        # Windows' CreateProcess caps a command line at 32767 chars; a title with many subtitle
        # tracks can push the single FFmpeg command past that (WinError 206). Split the subtitle
        # groups across chained FFmpeg invocations when the command would overflow the cap; each
        # chunk stays under max_chars, so every command launches successfully.
        max_command_chars = 30000
        if subtitle_arg_groups and len(subprocess.list2cmdline(full_command)) > max_command_chars:
            commands, intermediates = _chunked_ffmpeg_commands(
                cl=cl,
                va_inputs=va_inputs,
                va_maps=va_maps,
                va_meta=va_meta,
                va_input_count=va_input_count,
                subtitle_groups=subtitle_arg_groups,
                chapters_path=chapters_path,
                set_title=bool(config.muxing.get("set_title", True)),
                title=title,
                sample_duration=(config.sample[1] - config.sample[0]) if config.sample else None,
                output_path=output_path,
                max_chars=max_command_chars,
            )
        else:
            commands = [full_command]
            intermediates = []

        log_event(
            "mux_start",
            level="INFO",
            message=(f"Muxing {len(self.videos)}V/{len(self.audio)}A/{len(self.subtitles)}S -> {output_path.name}"),
            context={
                "title": title,
                "output_path": str(output_path),
                "muxer": str(binaries.FFMPEG),
                "command": commands[0],
                "command_count": len(commands),
                "video_count": len(self.videos),
                "audio_count": len(self.audio),
                "subtitle_count": len(self.subtitles),
                "attachment_count": len(self.attachments),
                "has_chapters": bool(self.chapters),
                "video_tracks": [
                    {"id": v.id, "codec": getattr(v, "codec", None), "language": str(v.language)} for v in self.videos
                ],
                "audio_tracks": [
                    {"id": a.id, "codec": getattr(a, "codec", None), "language": str(a.language)} for a in self.audio
                ],
                "subtitle_tracks": [
                    {"id": s.id, "codec": getattr(s, "codec", None), "language": str(s.language)}
                    for s in self.subtitles
                ],
            },
        )

        # Launch each FFmpeg command directly; only when one still exceeds the batch-safe
        # threshold do we indirect through a batch file so CreateProcess only sees a short line
        # (chcp 65001 keeps non-ASCII track titles intact when cmd decodes the file). cmd.exe
        # truncates batch lines at ~8191 chars, so the command is wrapped across lines at
        # argument boundaries (joined by ^, cmd's line continuation). A chunked mux runs the
        # commands in order: the first writes a temporary intermediate, later chunks remux it,
        # and the last writes output_path.
        errors: list[str] = []
        warnings: list[str] = []
        mux_start_time = time.monotonic()
        returncode = 0
        try:
            for chunk_i, command in enumerate(commands):
                bat_path: Path | None = None
                popen_command: list[str] = command
                if len(subprocess.list2cmdline(command)) > 30000:
                    bat_path = config.directories.temp / f"mux_{os.getpid()}_{threading.get_ident()}.bat"
                    bat_path.write_text(
                        "@echo off\r\nchcp 65001 >nul\r\n" + _wrap_bat_command(command) + "\r\n",
                        encoding="utf-8",
                    )
                    popen_command = ["cmd", "/c", str(bat_path)]

                try:
                    # FFmpeg reports progress and diagnostics on stderr; it has no mkvmerge --gui-mode.
                    p = subprocess.Popen(
                        popen_command,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                    )
                    assert p.stderr is not None
                    for line in iter(p.stderr.readline, ""):
                        line = line.strip()
                        if not line:
                            continue
                        low = line.lower()
                        if progress and total_length and "time=" in line:
                            # FFmpeg stats carry "time=HH:MM:SS.cs"; turn elapsed time into a
                            # percentage. For a chunked mux, scale the chunk's progress into the
                            # overall range so the bar advances monotonically across chunks.
                            if match := re.search(r"time=(\d+):(\d+):(\d+)(?:\.(\d+))?", line):
                                hours, minutes, seconds, frac = match.groups()
                                elapsed = int(hours) * 3600 + int(minutes) * 60 + int(seconds)
                                if frac:
                                    elapsed += int(frac) / (10 ** len(frac))
                                if total_length > 0:
                                    overall = (chunk_i + min(1.0, elapsed / total_length)) / len(commands) * 100
                                    progress(total=100, completed=min(100, round(overall)))
                        if "error" in low:
                            errors.append(line)
                        elif "warning" in low:
                            warnings.append(line)

                    rc = p.wait()
                finally:
                    if bat_path:
                        bat_path.unlink(missing_ok=True)

                if rc != 0:
                    returncode = rc
                    break

            mux_duration_ms = round((time.monotonic() - mux_start_time) * 1000, 1)
            output_size = output_path.stat().st_size if output_path and output_path.exists() else 0

            if returncode != 0 or errors:
                log_event(
                    "mux_failed",
                    level="ERROR",
                    message=f"FFmpeg exited with code {returncode}",
                    context={
                        "returncode": returncode,
                        "output_path": str(output_path),
                        "errors": errors,
                        "warnings": warnings,
                        "duration_ms": mux_duration_ms,
                    },
                )
            else:
                log_event(
                    "mux_complete",
                    level="INFO",
                    message=(
                        f"Muxed {output_path.name} ({output_size} bytes) in {mux_duration_ms}ms"
                        + (f" with {len(warnings)} warning(s)" if warnings else "")
                    ),
                    context={
                        "output_path": str(output_path),
                        "output_exists": output_path.exists() if output_path else False,
                        "output_size": output_size,
                        "duration_ms": mux_duration_ms,
                        "returncode": returncode,
                        "warnings": warnings,
                    },
                )

            return output_path, returncode, errors
        finally:
            for path in intermediates:
                path.unlink(missing_ok=True)
            if chapters_path:
                chapters_path.unlink()
            for path in cleaned:
                path.unlink(missing_ok=True)
            if delete:
                for track in self:
                    track.delete()
                for attachment in self.attachments:
                    attachment.delete()


__all__ = ("Tracks",)

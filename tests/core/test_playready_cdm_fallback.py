"""The PlayReady CDM fallback: a rejected CDM walks to the next available one, exhaustion cancels.

The run tolerates one error from a PlayReady licence — the CDM being rejected — and falls back
to the other available PlayReady CDMs before cancelling. These tests cover the walk: the first
attempt uses the picked CDM, a rejection loads the next device, the chooser follows the device
that licenses, a load failure skips a device, and only the exhaustion of the pool propagates the
last rejection.
"""

from __future__ import annotations

import base64
import logging
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from pyplayready.system.pssh import PSSH as PlayReadyPSSH

import unshackle.core.cdm.loader as loader_mod
from unshackle.core.cdm.fallback import (
    PlayReadyCdmFallback,
    playready_device_names,
    with_cdm_fallback,
    with_cdm_stage_fallback,
)
from unshackle.core.config import config
from unshackle.core.constants import DownloadCancelled
from unshackle.core.drm import PlayReady

pytestmark = pytest.mark.unit

KID = UUID("00112233-4455-6677-8899-aabbccddeeff")


def _playready_drm() -> PlayReady:
    """A PlayReady DRM of one KID, built from a WRMHEADER the way a track carries it."""
    kid_xml = f'<KID ALGID="AESCTR" VALUE="{base64.b64encode(KID.bytes_le).decode()}"></KID>'
    header = (
        '<WRMHEADER xmlns="http://schemas.microsoft.com/DRM/2007/03/PlayReadyHeader" version="4.3.0.0">'
        f"<DATA><PROTECTINFO><KIDS>{kid_xml}</KIDS></PROTECTINFO></DATA></WRMHEADER>"
    ).encode("utf-16-le")
    pro = PlayReadyPSSH.PlayreadyHeader.build(
        {"length": 6 + 4 + len(header), "records": [{"type": 1, "length": len(header), "data": header}]}
    )
    return PlayReady(pssh=PlayReadyPSSH(pro), kid=KID, pssh_b64=base64.b64encode(pro).decode())


def _chain(name: str) -> SimpleNamespace:
    """A certificate chain whose name says the device it belongs to."""
    return SimpleNamespace(get_name=lambda: name)


def _stub_cdm(name: str) -> SimpleNamespace:
    """A PlayReady CDM stand-in: its DRM system and the device name of its chain."""
    return SimpleNamespace(is_playready=True, certificate_chain=_chain(name), security_level=3000)


class StubDrm:
    """A DRM whose ``get_content_keys`` follows a scripted outcome per attempt."""

    def __init__(self, outcomes: list[Any]) -> None:
        self.outcomes = list(outcomes)
        self.tried: list[Any] = []
        self.forget_calls = 0

    def get_content_keys(self, cdm: Any, licence: Any, certificate: Any) -> None:
        self.tried.append(cdm)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome

    def forget_refused_headers(self) -> None:
        self.forget_calls += 1


def _factory(drm: StubDrm) -> Any:
    """The ``get_keys`` factory of a track: one partial per CDM the fallback tries."""
    return lambda cdm: partial(drm.get_content_keys, cdm=cdm, licence=None, certificate=None)


def test_a_rejected_cdm_licenses_from_the_next_playready_cdm(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The start CDM is refused, the device it is skips as the same one, a device that fails to load is
    skipped, and the next device licenses; the chooser follows the device that licensed."""
    start = _stub_cdm("pr_first")  # the pool's first device is the one the run started with
    first, second = _stub_cdm("pr_first"), _stub_cdm("pr_second")
    loaded = {"pr_first": first, "pr_bad": None, "pr_second": second}

    def load(name: str, **_: Any) -> Any:
        if name == "pr_bad":
            raise ValueError("pr_bad does not exist or is not a file")
        return loaded[name]

    monkeypatch.setattr(loader_mod, "load_cdm", load)
    monkeypatch.setattr(
        "unshackle.core.cdm.fallback.playready_device_names", lambda: ["pr_first", "pr_bad", "pr_second"]
    )
    drm = StubDrm([ValueError("DRM_E_DEVCERT_REVOKED"), None])
    chooser = SimpleNamespace(cdm=start)

    with caplog.at_level(logging.INFO, logger="cdm"):
        PlayReadyCdmFallback(chooser, drm, start, _factory(drm)).get_keys()

    assert drm.tried == [start, second]
    assert chooser.cdm is second
    assert drm.forget_calls == 1  # the refused headers were let be licensed again
    assert "trying the next PlayReady CDM pr_second" in caplog.text
    assert "pr_bad failed to load and was skipped" in caplog.text
    assert "Loaded PlayReady CDM: pr_second (L3000)" in caplog.text


def test_every_cdm_rejected_propagates_the_last_rejection(monkeypatch: pytest.MonkeyPatch) -> None:
    """When no PlayReady CDM is left the last rejection propagates and the download cancels."""
    start = _stub_cdm("pr_start")
    loaded = {"pr_a": _stub_cdm("pr_a"), "pr_b": _stub_cdm("pr_b")}
    monkeypatch.setattr(loader_mod, "load_cdm", lambda name, **_: loaded[name])
    monkeypatch.setattr(
        "unshackle.core.cdm.fallback.playready_device_names", lambda: ["pr_a", "pr_b"]
    )
    drm = StubDrm([ValueError("revoked a"), ValueError("revoked b"), ValueError("revoked c")])

    with pytest.raises(ValueError, match="revoked c"):
        PlayReadyCdmFallback(SimpleNamespace(cdm=start), drm, start, _factory(drm)).get_keys()

    assert len(drm.tried) == 3  # the start plus both devices of the pool


def test_a_cancelled_download_does_not_fall_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """A DownloadCancelled propagates without trying another CDM: the run stopped, not the CDM."""
    monkeypatch.setattr("unshackle.core.cdm.fallback.playready_device_names", lambda: ["pr_a"])
    start = _stub_cdm("pr_start")
    drm = StubDrm([DownloadCancelled()])

    with pytest.raises(DownloadCancelled):
        PlayReadyCdmFallback(SimpleNamespace(cdm=start), drm, start, _factory(drm)).get_keys()

    assert drm.tried == [start]


def test_the_pool_reads_the_device_folders_registered_devices_and_remote_entries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The prds folder first, then the wvds folder, then the registered .prd devices, then the
    remote_cdm entries of the PlayReady system, each source without a repeat of an earlier name."""
    prds, wvds = tmp_path / "PRDs", tmp_path / "WVDs"
    prds.mkdir()
    wvds.mkdir()
    for name in ("b_device", "a_device"):
        (prds / f"{name}.prd").touch()
    (wvds / "c_device.prd").touch()
    (wvds / "d_device.wvd").touch()  # a Widevine file is not a PlayReady device
    registered = tmp_path / "extra_device.prd"
    registered.touch()

    monkeypatch.setattr(config, "directories", SimpleNamespace(prds=prds, wvds=wvds), raising=False)
    monkeypatch.setattr(config, "remote_cdm", [
        {"name": "remote_wv", "device_type": "WIDEVINE"},
        {"name": "remote_pr", "device_type": "PLAYREADY"},
        {"name": "remote_pr", "type": "custom_api", "device": {"type": "PLAYREADY"}},
    ], raising=False)
    monkeypatch.setitem(loader_mod.EXTRA_DEVICES, "a_device", registered)  # a registered .prd, same name as a folder file

    assert playready_device_names() == ["a_device", "b_device", "c_device", "remote_pr"]


def test_a_registered_device_of_another_suffix_is_in_the_pool(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A registered .wvd is a Widevine device and stays out of the PlayReady pool."""
    wvd = tmp_path / "registered.wvd"
    wvd.touch()
    monkeypatch.setattr(config, "directories", SimpleNamespace(prds=tmp_path, wvds=tmp_path), raising=False)
    monkeypatch.setattr(config, "remote_cdm", [], raising=False)
    monkeypatch.setitem(loader_mod.EXTRA_DEVICES, "registered_wv", wvd)

    assert playready_device_names() == []


def test_a_non_playready_drm_licenses_through_the_cdm_it_was_given() -> None:
    """Only a PlayReady DRM walks the CDMs; any other DRM licenses through its own CDM."""
    seen: list[Any] = []

    def factory(cdm: Any) -> Any:
        seen.append(cdm)
        return lambda: None

    get_keys = with_cdm_fallback(SimpleNamespace(), factory, "wv_device")

    assert get_keys() is None
    assert seen == ["wv_device"]


def test_a_playready_drm_gets_the_fallback_walk() -> None:
    """A PlayReady DRM gets the fallback callable, whose first attempt is the CDM the run picked."""
    drm = _playready_drm()

    get_keys = with_cdm_fallback(drm, lambda cdm: (lambda: None), drm)

    assert isinstance(get_keys.__self__, PlayReadyCdmFallback)
    assert get_keys.__self__.start is drm


def test_forget_refused_headers_lets_every_header_be_licensed_again() -> None:
    """The retry with a new CDM re-challenges the refused headers, keeping the keys already licensed."""
    drm = _playready_drm()
    drm._refused_headers.add("header-a")
    drm.content_keys[KID] = "0000000000000000000000000000000a"

    drm.forget_refused_headers()

    assert drm._refused_headers == set()
    assert drm.content_keys == {KID: "0000000000000000000000000000000a"}


def test_the_licensed_manifest_stage_walks_to_the_next_playready_cdm(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A licensedManifest-style stage rejected by the start CDM licenses from the next PlayReady CDM.

    The manifest-stage fallback runs before _prepare_drm: a CDM the licence server rejects at the
    licensedManifest stage (the playapi-1044 family) is replaced by the next device of the pool,
    and the chooser follows the device that licenses the manifest.
    """
    start = _stub_cdm("pr_start")
    second = _stub_cdm("pr_second")
    monkeypatch.setattr(loader_mod, "load_cdm", lambda name, **_: {"pr_second": second}[name])
    monkeypatch.setattr("unshackle.core.cdm.fallback.playready_device_names", lambda: ["pr_second"])

    seen: list[Any] = []
    outcomes: list[Any] = [ValueError("playapi-1044 IssueLicensePolicyError"), "manifest-ok"]

    def stage(cdm: Any) -> Any:
        seen.append(cdm)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    chooser = SimpleNamespace(cdm=start)
    with caplog.at_level(logging.INFO, logger="cdm"):
        result = with_cdm_stage_fallback("playready", stage, chooser=chooser, start_cdm=start)

    assert result == "manifest-ok"
    assert seen == [start, second]  # the start CDM was rejected at the stage, the next one licensed it
    assert chooser.cdm is second  # the chooser follows the device that licensed
    assert "trying the next PlayReady CDM pr_second" in caplog.text


def test_the_licensed_manifest_stage_exhaustion_propagates_the_last_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When every PlayReady CDM is rejected at the stage, the last rejection propagates and the run cancels."""
    start = _stub_cdm("pr_start")
    loaded = {"pr_a": _stub_cdm("pr_a"), "pr_b": _stub_cdm("pr_b")}
    monkeypatch.setattr(loader_mod, "load_cdm", lambda name, **_: loaded[name])
    monkeypatch.setattr("unshackle.core.cdm.fallback.playready_device_names", lambda: ["pr_a", "pr_b"])

    seen: list[Any] = []

    def stage(cdm: Any) -> Any:
        seen.append(cdm)
        raise ValueError(f"1044 rejected {cdm.certificate_chain.get_name()}")

    with pytest.raises(ValueError, match="1044 rejected pr_b"):
        with_cdm_stage_fallback("playready", stage, start_cdm=start)

    assert len(seen) == 3  # the start plus both devices of the pool

"""The Widevine CDM fallback: another .wvd is tried when the selected CDM is rejected, and the run only
cancels once every Widevine CDM of the system has been tried."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
from pywidevine.pssh import PSSH

from unshackle.core.cdm.fallback import WidevineCdmFallback, widevine_device_names, with_cdm_fallback
from unshackle.core.constants import DownloadCancelled
from unshackle.core.drm import Widevine
from tests.core.key_resolver import key_table, resolver

KID = UUID("00112233-4455-6677-8899-aabbccddeeff")
KEY = bytes.fromhex("00000000000000000000000000000001")


class FakeKey:
    def __init__(self, kid: UUID, key: bytes) -> None:
        self.kid = kid
        self.key = key


class FakeCdm:
    """A stand-in Widevine CDM with the surface ``get_content_keys`` and ``cdm_summary`` read."""

    is_playready = False
    service_certificate_challenge = b"cert-challenge"
    system_id = 0xABCD
    security_level = 3

    def __init__(self, name: str) -> None:
        self.name = name

    def open(self) -> bytes:
        return b"sid"

    def close(self, session_id: bytes) -> None:
        pass

    def get_license_challenge(self, session_id: bytes, pssh: Any) -> bytes:
        return b"challenge"

    def parse_license(self, session_id: bytes, licence: Any) -> None:
        pass

    def get_keys(self, session_id: bytes, type_: Any = None) -> list:
        return [FakeKey(KID, KEY)]


class RejectingCdm(FakeCdm):
    """A Widevine CDM whose licence the service rejects: parse_license fails, so no content key comes back."""

    def parse_license(self, session_id: bytes, licence: Any) -> None:
        raise ValueError("licence rejected: INSUFFICIENT_SECURITY")


def _widevine_drm() -> Widevine:
    return Widevine(pssh=PSSH.new(system_id=PSSH.SystemId.Widevine, key_ids=[KID]), kid=KID)


def test_widevine_device_names_lists_the_wvd_devices(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "wvds").mkdir()
    (tmp_path / "wvds" / "device.wvd").write_bytes(b"wvd")
    (tmp_path / "wvds" / "android_l3.wvd").write_bytes(b"wvd")
    (tmp_path / "prds").mkdir()
    (tmp_path / "prds" / "tv.prd").write_bytes(b"prd")
    remote = [{"name": "remote_wv", "type": "custom_api", "device": {"type": "WIDEVINE"}}]
    monkeypatch.setattr(
        "unshackle.core.config.config",
        SimpleNamespace(
            directories=SimpleNamespace(wvds=tmp_path / "wvds", prds=tmp_path / "prds"),
            remote_cdm=remote,
        ),
    )

    assert widevine_device_names() == ["android_l3", "device", "remote_wv"]


def test_with_cdm_fallback_gives_a_widevine_drm_the_widevine_fallback() -> None:
    drm = _widevine_drm()
    keys = with_cdm_fallback(drm, lambda cdm: (lambda: None), FakeCdm("device"))

    assert isinstance(keys.__self__, WidevineCdmFallback)


def test_widevine_fallback_retries_the_next_cdm_when_one_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("unshackle.core.cdm.fallback.widevine_device_names", lambda: ["first", "second"])
    monkeypatch.setattr("unshackle.core.cdm.loader.load_cdm", lambda name, service_name="": FakeCdm(name))
    drm = _widevine_drm()
    tried: list[str] = []

    def factory(cdm: Any):
        def call() -> None:
            tried.append(cdm.name)
            if cdm.name == "first":
                raise ValueError("licence rejected: errorCode -42604")
            drm.content_keys[KID] = KEY.hex()

        return call

    WidevineCdmFallback(None, drm, RejectingCdm("first"), factory).get_keys()

    assert tried == ["first", "second"]  # the rejected CDM moved on to the next one
    assert drm.content_keys == {KID: KEY.hex()}


def test_widevine_fallback_raises_the_last_error_when_every_cdm_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("unshackle.core.cdm.fallback.widevine_device_names", lambda: ["first", "second"])
    monkeypatch.setattr("unshackle.core.cdm.loader.load_cdm", lambda name, service_name="": FakeCdm(name))
    drm = _widevine_drm()

    def factory(cdm: Any):
        def call() -> None:
            raise ValueError(f"licence rejected by {cdm.name}")

        return call

    with pytest.raises(ValueError, match="licence rejected by second"):
        WidevineCdmFallback(None, drm, RejectingCdm("first"), factory).get_keys()


def test_widevine_fallback_reraises_a_cancellation_without_retrying(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("unshackle.core.cdm.fallback.widevine_device_names", lambda: ["first", "second"])
    monkeypatch.setattr("unshackle.core.cdm.loader.load_cdm", lambda name, service_name="": FakeCdm(name))
    drm = _widevine_drm()
    tried: list[str] = []

    def factory(cdm: Any):
        def call() -> None:
            tried.append(cdm.name)
            raise DownloadCancelled()

        return call

    with pytest.raises(DownloadCancelled):
        WidevineCdmFallback(None, drm, RejectingCdm("first"), factory).get_keys()

    assert tried == ["first"]  # a cancellation stops the fallback at once


def test_the_resolver_licenses_with_a_fallback_cdm(monkeypatch: pytest.MonkeyPatch) -> None:
    """End to end: the selected Widevine CDM is rejected, so the resolver licenses with the next one."""
    monkeypatch.setattr("unshackle.core.cdm.fallback.widevine_device_names", lambda: ["device", "android_l3"])
    monkeypatch.setattr("unshackle.core.cdm.loader.load_cdm", lambda name, service_name="": FakeCdm(name))
    keys = resolver(cdm=RejectingCdm("device"), tag="TEST")
    drm = _widevine_drm()
    track = SimpleNamespace(drm=[drm], id="track", height=None)

    keys.licence_for(track, None, key_table())(drm, track_kid=KID)

    assert drm.content_keys == {KID: KEY.hex()}

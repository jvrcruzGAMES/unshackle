"""Automatic Widevine device-type selection: android or chrome, derived from the CDM's own attributes.

The derivation reads the ClientIdentification attributes a CDM carries (application name, device
model, architecture), falls back to its declared device type, then to a device name, and finally to
the generic browser device. The real ``drm_devices`` WVDs anchor the attribute rules to evidence.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from pywidevine.device import Device, DeviceTypes

from unshackle.core.cdm.device_type import (
    ANDROID,
    CHROME,
    derive_device_type,
    derive_from_attributes,
    device_type_from_string,
    to_device_type,
)

pytestmark = pytest.mark.unit

DRM_DEVICES = Path(__file__).resolve().parents[3] / "drm_devices"


def _info(**pairs: str) -> SimpleNamespace:
    """A ClientIdentification-like proto: ``client_info`` as name/value objects."""
    return SimpleNamespace(client_info=[SimpleNamespace(name=k, value=v) for k, v in pairs.items()])


def _cdm(client_id: SimpleNamespace | None = None, **attrs: object) -> SimpleNamespace:
    """A CDM-like object carrying a client_id proto and any extra attributes."""
    return SimpleNamespace(client_id=client_id, **attrs)


def test_android_attributes_pick_android():
    """The real device.wvd evidence: com.android.* app, Android model, arm64 ABI."""
    info = {
        "application_name": "com.android.chrome",
        "model_name": "sdk_gphone64_x86_64",
        "architecture_name": "arm64-v8a",
        "company_name": "Appetize.io",
    }
    assert derive_from_attributes(info) == ANDROID
    assert derive_device_type(_cdm(_info(**info))) == ANDROID


def test_chrome_attributes_pick_chrome():
    """A browser CDM's attributes: a Chrome application name."""
    info = {"application_name": "Chrome", "model_name": "Desktop"}
    assert derive_from_attributes(info) == CHROME
    assert derive_device_type(_cdm(_info(**info))) == CHROME


def test_empty_attributes_give_no_signal():
    """No client_info pairs: the derivation returns None so the caller falls back."""
    assert derive_from_attributes({}) is None


def test_declared_device_type_fallback():
    """No attribute signal: the declared DeviceTypes decides."""
    assert derive_device_type(_cdm(None, type=DeviceTypes.ANDROID)) == ANDROID
    assert derive_device_type(_cdm(None, type=DeviceTypes.CHROME)) == CHROME


def test_device_name_fallback_for_remote_cdms():
    """A remote CDM with no proto: its device name decides."""
    assert derive_device_type(SimpleNamespace(device_name="AndroidTV-CDM")) == ANDROID
    assert derive_device_type(SimpleNamespace(device_name="ChromeCDM")) == CHROME


def test_no_evidence_defaults_to_chrome():
    """A CDM that carries nothing maps to the generic browser device."""
    assert derive_device_type(SimpleNamespace()) == CHROME


def test_cdm_private_client_id_is_read():
    """pywidevine's Cdm keeps its proto private as _Cdm__client_id; the derivation reads it too."""
    cdm = SimpleNamespace(**{"_Cdm__client_id": _info(application_name="com.android.youtube", architecture_name="x86_64")})
    assert derive_device_type(cdm) == ANDROID


def test_device_type_from_string():
    """Android keywords win; anything unrecognised defaults to chrome."""
    assert device_type_from_string("ANDROID") == ANDROID
    assert device_type_from_string("android_l3") == ANDROID
    assert device_type_from_string("PlayReady") == CHROME
    assert device_type_from_string("") == CHROME
    assert device_type_from_string(None) == CHROME


def test_to_device_type_maps_to_pywidevine_enum():
    """The android/chrome strings map to pywidevine DeviceTypes; enum members pass through."""
    assert to_device_type("android") is DeviceTypes.ANDROID
    assert to_device_type("chrome") is DeviceTypes.CHROME
    assert to_device_type(DeviceTypes.ANDROID) is DeviceTypes.ANDROID


@pytest.mark.parametrize(
    "wvd_name",
    ["device.wvd", "generated_android_l3.wvd"],
)
def test_real_wvd_devices_derive_android(wvd_name: str):
    """The two real WVDs in drm_devices/ are Android devices and derive android."""
    path = DRM_DEVICES / wvd_name
    if not path.exists():
        pytest.skip(f"{path} not present")
    device = Device.load(path)
    assert device.type is DeviceTypes.ANDROID
    assert derive_device_type(device) == ANDROID
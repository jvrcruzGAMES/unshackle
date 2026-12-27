"""Automatic Widevine device-type selection: android or chrome, derived from the CDM itself.

The device type a licence request and the ESN / client profile present is not hard-coded nor user-picked:
it is derived from the Widevine CDM's own attributes — its ClientIdentification proto (device model,
application name, architecture), its security level and its system id. The derivation is general: any
Widevine CDM (a local .wvd device, an HTTP/remote CDM, a plugin device) maps to ``android`` or ``chrome``
from the evidence the CDM carries.

Signals, in order of precedence:

1. The CDM's ``client_info`` attributes — the device model, application name and architecture inside its
   ClientIdentification proto. Android package names (``com.android.*``), Android ABIs (``arm64-v8a``,
   ``x86_64``, ...), OEMCrypto attributes, Android build fingerprints and Android model names point at
   ``android``; browser names (``chrome``, ``chromium``, ...) point at ``chrome``.
2. The declared device type — a ``pywidevine.device.DeviceTypes`` value or a type string — when the CDM
   exposes one and the attributes above give no signal.
3. The device name — for remote CDMs that carry no proto.

``security_level`` and ``system_id`` are read alongside: on their own they do not split android from
chrome, but they are the facts a service folds into its ESN (the Netflix ESN, for example, embeds the
security level and the CDM's system id), so the derivation hands them to the caller untouched.
"""

from __future__ import annotations

from typing import Any

ANDROID = "android"
CHROME = "chrome"

#: CPU ABIs Android ships; an ``architecture_name`` among these is an Android signal.
ANDROID_ABIS = frozenset({"arm64-v8a", "armeabi-v7a", "armeabi", "x86", "x86_64"})

#: Substrings of a type/name string that mark an Android device.
_ANDROID_STRINGS = ("android", "droid")

#: Application names that mark a Chrome/browser device.
_CHROME_APPS = ("chrome", "chromium", "google chrome")


def derive_device_type(cdm: Any) -> str:
    """Derive the Widevine device type — ``android`` or ``chrome`` — from a CDM's own attributes.

    Works on any CDM-like object: a ``pywidevine.cdm.Cdm`` or ``pywidevine.device.Device`` (a local
    .wvd), an HTTP/remote CDM, or a plugin device. The derivation is evidence-driven: the CDM's
    ClientIdentification attributes (device model, application name, architecture) decide first, with
    the declared device type and the device name as fallbacks. It never hard-codes a value nor asks
    the caller to pick one.
    """
    info = _client_info(cdm)
    security_level = getattr(cdm, "security_level", None)
    system_id = getattr(cdm, "system_id", None)

    # The CDM's own attributes decide first.
    derived = derive_from_attributes(info, security_level=security_level, system_id=system_id)
    if derived is not None:
        return derived

    # No attribute signal: the declared device type (WVD header / config), if the CDM carries one.
    declared = _declared_device_type(cdm)
    if declared is not None:
        return _normalize(declared)

    # Still nothing: a remote CDM's device name.
    name = getattr(cdm, "device_name", None)
    if name:
        return device_type_from_string(str(name))

    # Last resort: the generic browser default.
    return CHROME


def derive_from_attributes(
    client_info: dict[str, str],
    security_level: int | None = None,
    system_id: int | None = None,
) -> str | None:
    """Derive ``android`` or ``chrome`` from raw CDM attributes, or None when they give no signal.

    ``client_info`` is the ClientIdentification proto's name/value pairs (device model, application
    name, architecture, ...). ``security_level`` and ``system_id`` are read for the caller's ESN use;
    the android/chrome split is decided by the device-model and application attributes. Returns None
    when the attributes are empty or split the signals evenly, so the caller can fall back to the
    declared device type.
    """
    android = chrome = 0
    app = str(client_info.get("application_name", "")).lower()
    arch = str(client_info.get("architecture_name", "")).lower()
    build = str(client_info.get("build_info", ""))
    model = str(
        client_info.get("model_name") or client_info.get("device_name") or client_info.get("product_name") or ""
    )

    # Android signals: package, ABI, OEMCrypto, build fingerprint, model name.
    if app.startswith("com.android."):
        android += 1
    if arch in ANDROID_ABIS:
        android += 1
    if any(key.lower().startswith("oem_crypto") for key in client_info):
        android += 1
    if _android_build(build):
        android += 1
    if "android" in model.lower():
        android += 1

    # Chrome / browser signals: application name.
    if app in _CHROME_APPS or app.startswith("com.google.chrome"):
        chrome += 1
    if any(token in app for token in ("firefox", "safari", "edge", "opera")):
        chrome += 1

    if android > chrome:
        return ANDROID
    if chrome > android:
        return CHROME
    return None


def device_type_from_string(value: Any) -> str:
    """Map a device-type string (config, CLI, device name) to ``android`` or ``chrome``.

    Used where no CDM proto is available (an HTTP CDM's config, a device name). An Android keyword wins
    over a Chrome one; anything unrecognised defaults to ``chrome``, the generic browser device.
    """
    text = str(value or "").strip().lower()
    if any(token in text for token in _ANDROID_STRINGS):
        return ANDROID
    return CHROME


def to_device_type(value: Any):
    """Map an ``android``/``chrome`` string (or a ``DeviceTypes`` value) to a ``pywidevine.device.DeviceTypes``."""
    from pywidevine.device import DeviceTypes

    if isinstance(value, DeviceTypes):
        return value
    text = str(getattr(value, "name", value) or "")
    if any(token in text.lower() for token in _ANDROID_STRINGS):
        return DeviceTypes.ANDROID
    return DeviceTypes.CHROME


def _client_info(cdm: Any) -> dict[str, str]:
    """The ClientIdentification proto's ``client_info`` pairs as a dict, from whatever attribute holds it.

    A ``Device`` exposes the proto as ``client_id``; a ``pywidevine.cdm.Cdm`` keeps it private as
    ``_Cdm__client_id``. Both are read so the derivation works on a built CDM as well as on a device.
    """
    for attr in ("client_id", "_Cdm__client_id"):
        client_id = getattr(cdm, attr, None)
        info = getattr(client_id, "client_info", None)
        if info:
            return {str(item.name): str(item.value) for item in info}
    return {}


def _declared_device_type(cdm: Any) -> Any:
    """The CDM's declared device type (``device_type`` on a Cdm/HttpCdm, ``type`` on a Device), or None."""
    for attr in ("device_type", "type"):
        value = getattr(cdm, attr, None)
        if value is not None:
            return value
    return None


def _normalize(value: Any) -> str:
    """Normalise a declared device type (enum member or string) to ``android`` or ``chrome``."""
    return device_type_from_string(getattr(value, "name", value))


def _android_build(build: str) -> bool:
    """Whether a ``build_info`` string looks like an Android build fingerprint (``mfr/product/device:ver/...``)."""
    return "/" in build and ":" in build


__all__ = (
    "ANDROID",
    "CHROME",
    "derive_device_type",
    "derive_from_attributes",
    "device_type_from_string",
    "to_device_type",
)

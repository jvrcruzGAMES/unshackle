"""CDM fallback: when the selected CDM is rejected, try the next available one of the same DRM system.

The only error a run tolerates is a CDM rejection: the licence server refusing the challenge, or the
CDM failing to obtain the content keys — a revoked device certificate (``DRM_E_DEVCERT_REVOKED``), an
empty or unparseable licence, no key for the track's KID, an Apple ``status -1021`` rejection, a
Netflix playapi-1044 policy error. When the selected CDM is rejected the run loads the next available
device of the same system (PlayReady or Widevine) and licenses again; only when every available CDM of
that system is rejected does the last rejection propagate and cancel the download.

The pool a run falls back through: every device file of the matching suffix in the device folders
(``directories.wvds`` then ``directories.prds`` for Widevine; ``directories.prds`` then
``directories.wvds`` for PlayReady), every device registered with
:func:`unshackle.core.cdm.loader.register_device`, and every ``remote_cdm`` entry of that DRM system.
Devices load lazily in that order; a device that fails to load is skipped with a warning. The content
keys a previous CDM already licensed stay on the DRM, and the chooser's ``cdm`` follows the device that
licenses, so the rest of the run starts from it.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

log = logging.getLogger("cdm")


def playready_device_names() -> list[str]:
    """The names of every PlayReady CDM a run can license with, in fallback order.

    The ``.prd`` device files of ``directories.prds`` then ``directories.wvds`` (sorted), the
    ``.prd`` devices registered with :func:`unshackle.core.cdm.loader.register_device` (sorted),
    and the ``remote_cdm`` entries whose DRM system is PlayReady (config order). A name the
    three sources share appears once, at its first source.
    """
    from unshackle.core.cdm.loader import EXTRA_DEVICES, entry_system
    from unshackle.core.config import config

    names: list[str] = []
    seen: set[str] = set()

    def add(name: str) -> None:
        if name and name not in seen:
            seen.add(name)
            names.append(name)

    for directory in (config.directories.prds, config.directories.wvds):
        try:
            for path in sorted(directory.glob("*.prd")):
                add(path.stem)
        except OSError:
            continue
    for name in sorted(EXTRA_DEVICES):
        if EXTRA_DEVICES[name].suffix.lower() == ".prd":
            add(name)
    for entry in config.remote_cdm or []:
        if entry_system(entry) == "playready" and entry.get("name"):
            add(str(entry["name"]))
    return names


def widevine_device_names() -> list[str]:
    """The names of every Widevine CDM a run can license with, in fallback order.

    The ``.wvd`` device files of ``directories.wvds`` then ``directories.prds`` (sorted), the
    ``.wvd`` devices registered with :func:`unshackle.core.cdm.loader.register_device` (sorted),
    and the ``remote_cdm`` entries whose DRM system is Widevine (config order). A name the
    three sources share appears once, at its first source.
    """
    from unshackle.core.cdm.loader import EXTRA_DEVICES, entry_system
    from unshackle.core.config import config

    names: list[str] = []
    seen: set[str] = set()

    def add(name: str) -> None:
        if name and name not in seen:
            seen.add(name)
            names.append(name)

    for directory in (config.directories.wvds, config.directories.prds):
        try:
            for path in sorted(directory.glob("*.wvd")):
                add(path.stem)
        except OSError:
            continue
    for name in sorted(EXTRA_DEVICES):
        if EXTRA_DEVICES[name].suffix.lower() == ".wvd":
            add(name)
    for entry in config.remote_cdm or []:
        if entry_system(entry) == "widevine" and entry.get("name"):
            add(str(entry["name"]))
    return names


def _same_cdm_device(a: Any, b: Any) -> bool:
    """Whether two CDMs are the same device: the same object, or the same certificate chain name."""
    if a is b:
        return True
    chain_a = getattr(a, "certificate_chain", None)
    chain_b = getattr(b, "certificate_chain", None)
    if chain_a is not None and chain_b is not None:
        try:
            return chain_a.get_name() == chain_b.get_name()
        except Exception:
            return False
    return False


def _log_loaded_cdm(cdm: Any) -> None:
    """Log a CDM the way dl logs the device it loads: ``Loaded <system> CDM: <device> (L<level>)``."""
    from unshackle.commands.dl import cdm_summary

    info = cdm_summary(cdm)
    where = " Remote" if info["remote"] else ""
    level = info.get("security_level")
    tier = f" (L{level})" if isinstance(level, int) else f" ({level})" if level else ""
    log.info(f"Loaded {info['drm_type']}{where} CDM: {info['device']}{tier}")


def _load_next_cdm(
    pool: list[str], tried: set[str], is_system_cdm: Callable[[Any], bool], system_name: str, skip: Callable[[Any], bool] | None = None
) -> tuple[str, Any] | None:
    """The next untried CDM of ``pool`` that loads as ``system_name``; None when the pool is exhausted.

    A device that fails to load, loads as another DRM system, or that ``skip`` returns True for is
    passed over with a log line. The loaded device is logged the way dl logs a loaded CDM.
    """
    from unshackle.core.cdm.loader import load_cdm

    for name in pool:
        if name in tried:
            continue
        tried.add(name)
        try:
            cdm = load_cdm(name)
        except Exception as e:
            log.warning(f"{system_name} CDM {name} failed to load and was skipped: {e}")
            continue
        if not is_system_cdm(cdm):
            log.warning(f"{system_name} CDM {name} loaded as {type(cdm).__name__} and was skipped")
            continue
        if skip is not None and skip(cdm):
            log.debug(f"{system_name} CDM {name} was skipped")
            continue
        _log_loaded_cdm(cdm)
        return name, cdm
    return None


class PlayReadyCdmFallback:
    """Licenses a PlayReady DRM, falling back to the other available PlayReady CDMs on rejection.

    The first attempt uses the CDM the run picked (``start``). When that CDM is rejected — the
    licence server refused the challenge, or the CDM gave no content keys — the next available
    PlayReady device loads and licenses again; the chooser's ``cdm`` follows the device being
    tried, so the rest of the run starts from it. A ``DownloadCancelled`` propagates without a
    fallback. When no PlayReady CDM is left, the last rejection propagates and the download
    cancels: a CDM rejection is the one error the run tolerates.
    """

    def __init__(
        self, chooser: Any, drm: Any, start: Any, get_keys_factory: Callable[[Any], Any], track_kid: Any = None
    ) -> None:
        self.chooser = chooser
        self.drm = drm
        self.start = start
        self.get_keys_factory = get_keys_factory
        self.track_kid = track_kid

    def get_keys(self) -> None:
        """License ``self.drm``, walking the available PlayReady CDMs until one gives the content keys."""
        from unshackle.core.constants import DOWNLOAD_CANCELLED, DownloadCancelled
        from unshackle.core.utilities import log_event

        pool = playready_device_names()
        tried: set[str] = set()
        current = self.start
        current_name = _device_name(current)
        if current_name:
            tried.add(current_name)
        attempts = 0
        while True:
            attempts += 1
            try:
                self.get_keys_factory(current)()
                if self.track_kid is not None and _track_key_missing(self.drm, self.track_kid):
                    raise ValueError(f"the CDM returned no content key for the track KID {self.track_kid}")
                if attempts > 1:
                    log.info(f"PlayReady licensed from CDM after {attempts} attempt(s)")
                    log_event(
                        "playready_cdm_fallback_success",
                        level="INFO",
                        message=f"PlayReady licensed from CDM after {attempts} attempt(s)",
                        drm_type="PlayReady",
                        attempts=attempts,
                    )
                return
            except DownloadCancelled:
                raise
            except Exception as e:
                if DOWNLOAD_CANCELLED.is_set():
                    raise DownloadCancelled() from e
                reason = f"{type(e).__name__}: {e}"
                nxt = self._next_cdm(pool, tried)
                if nxt is None:
                    log.error(f"PlayReady CDM was rejected and no other PlayReady CDM is available: {reason}")
                    log_event(
                        "playready_cdm_fallback_exhausted",
                        level="ERROR",
                        message=f"Every available PlayReady CDM was rejected: {reason}",
                        drm_type="PlayReady",
                        attempts=attempts,
                    )
                    raise
                name, cdm = nxt
                log.warning(f"PlayReady CDM was rejected ({reason}); trying the next PlayReady CDM {name}")
                log_event(
                    "playready_cdm_fallback",
                    level="WARNING",
                    message=f"PlayReady CDM rejected ({reason}); trying {name}",
                    drm_type="PlayReady",
                    rejected=reason,
                    next_device=name,
                    attempt=attempts,
                )
                current_name, current = name, cdm
                try:
                    self.chooser.cdm = current
                except AttributeError:
                    pass  # a chooser that holds no cdm still licenses through the fallback
                self._reset_headers()

    def _next_cdm(self, pool: list[str], tried: set[str]) -> tuple[str, Any] | None:
        """The next PlayReady CDM of the pool that has not been tried yet; None when the pool is exhausted."""
        from unshackle.core.cdm.detect import is_playready_cdm

        return _load_next_cdm(pool, tried, is_playready_cdm, "PlayReady", skip=self._same_device)

    def _same_device(self, cdm: Any) -> bool:
        """Whether ``cdm`` is the device the run started with: the same object, or the same certificate chain."""
        return _same_cdm_device(self.start, cdm)

    def _reset_headers(self) -> None:
        """Let every WRM header be licensed again by the next CDM, keeping the keys already licensed."""
        forget = getattr(self.drm, "forget_refused_headers", None)
        if callable(forget):
            forget()


class WidevineCdmFallback:
    """Licenses a Widevine DRM, falling back to the other available Widevine CDMs on rejection.

    The first attempt uses the CDM the run picked (``start``). When that CDM is rejected — the
    licence server refused the challenge (an ``errorCode``, ``INSUFFICIENT_SECURITY``, a revoked
    device certificate), or the CDM gave no content keys — the next available Widevine device
    loads and licenses again; the chooser's ``cdm`` follows the device being tried, so the rest of
    the run starts from it. A ``DownloadCancelled`` propagates without a fallback. When no
    Widevine CDM is left, the last rejection propagates and the download cancels: a CDM rejection
    is the one error the run tolerates.
    """

    def __init__(
        self, chooser: Any, drm: Any, start: Any, get_keys_factory: Callable[[Any], Any], track_kid: Any = None
    ) -> None:
        self.chooser = chooser
        self.drm = drm
        self.start = start
        self.get_keys_factory = get_keys_factory
        self.track_kid = track_kid

    def get_keys(self) -> None:
        """License ``self.drm``, walking the available Widevine CDMs until one gives the content keys."""
        from unshackle.core.constants import DOWNLOAD_CANCELLED, DownloadCancelled
        from unshackle.core.utilities import log_event

        pool = widevine_device_names()
        tried: set[str] = set()
        current_name = _device_name(self.start)
        current = self.start
        attempts = 0
        while True:
            attempts += 1
            try:
                self.get_keys_factory(current)()
                if self.track_kid is not None and _track_key_missing(self.drm, self.track_kid):
                    raise ValueError(f"the CDM returned no content key for the track KID {self.track_kid}")
                if attempts > 1:
                    log.info(f"Widevine licensed from CDM after {attempts} attempt(s)")
                    log_event(
                        "widevine_cdm_fallback_success",
                        level="INFO",
                        message=f"Widevine licensed from CDM after {attempts} attempt(s)",
                        drm_type="Widevine",
                        attempts=attempts,
                    )
                return
            except DownloadCancelled:
                raise
            except Exception as e:
                if DOWNLOAD_CANCELLED.is_set():
                    raise DownloadCancelled() from e
                reason = f"{type(e).__name__}: {e}"
                nxt = self._next_cdm(pool, tried, current_name)
                if nxt is None:
                    log.error(f"Widevine CDM was rejected and no other Widevine CDM is available: {reason}")
                    log_event(
                        "widevine_cdm_fallback_exhausted",
                        level="ERROR",
                        message=f"Every available Widevine CDM was rejected: {reason}",
                        drm_type="Widevine",
                        attempts=attempts,
                    )
                    raise
                name, cdm = nxt
                log.warning(f"Widevine CDM was rejected ({reason}); trying the next Widevine CDM {name}")
                log_event(
                    "widevine_cdm_fallback",
                    level="WARNING",
                    message=f"Widevine CDM rejected ({reason}); trying {name}",
                    drm_type="Widevine",
                    rejected=reason,
                    next_device=name,
                    attempt=attempts,
                )
                current_name, current = name, cdm
                try:
                    self.chooser.cdm = current
                except AttributeError:
                    pass  # a chooser that holds no cdm still licenses through the fallback

    def _next_cdm(self, pool: list[str], tried: set[str], current_name: str) -> tuple[str, Any] | None:
        """The next Widevine CDM of the pool that has not been tried yet; None when the pool is exhausted."""
        from unshackle.core.cdm.detect import is_widevine_cdm

        if current_name:
            tried.add(current_name)
        return _load_next_cdm(pool, tried, is_widevine_cdm, "Widevine")


def _device_name(cdm: Any) -> str:
    """The name a CDM was loaded under (its ``name`` attribute), or an empty string."""
    name = getattr(cdm, "name", None)
    return str(name) if name else ""


def _track_key_missing(drm: Any, track_kid: Any) -> bool:
    """Whether the DRM has no usable content key for the track's KID: absent or null."""
    from unshackle.core.vault import is_null_key

    key = drm.content_keys.get(track_kid) if track_kid is not None else None
    return key is None or is_null_key(key)


def with_cdm_fallback(
    drm: Any, get_keys_factory: Callable[[Any], Any], start_cdm: Any, chooser: Any = None, track_kid: Any = None
) -> Callable[[], None]:
    """The ``get_keys`` callable for a track, with CDM fallback on rejection.

    For PlayReady the callable walks the available PlayReady CDMs (:class:`PlayReadyCdmFallback`); for
    Widevine, the available Widevine CDMs (:class:`WidevineCdmFallback`). In each a CDM the licence
    server rejects — or a CDM that cannot obtain the keys — is replaced by the next available device of
    the same system before the download cancels. A CDM that licenses but returns no content key for the
    track's ``track_kid`` counts as a rejection too, so the run tries another CDM. Any other DRM system
    licenses through the CDM it was given. ``chooser`` is the CDM chooser whose ``cdm`` follows the
    device that licenses, when the caller has one.
    """
    from unshackle.core.drm import PlayReady, Widevine

    if isinstance(drm, PlayReady):
        return PlayReadyCdmFallback(chooser, drm, start_cdm, get_keys_factory, track_kid).get_keys
    if isinstance(drm, Widevine):
        return WidevineCdmFallback(chooser, drm, start_cdm, get_keys_factory, track_kid).get_keys
    return get_keys_factory(start_cdm)


def with_cdm_stage_fallback(
    drm_system: str,
    stage: Callable[[Any], Any],
    chooser: Any = None,
    start_cdm: Any = None,
) -> Any:
    """Run a CDM-consuming stage across the CDM pool of a DRM system, with fallback on rejection.

    For stages that consume a CDM *before* per-track key resolution — a service's licensedManifest
    fetch embeds a CDM challenge, for instance — where a CDM rejection would otherwise cancel the
    run before the :func:`with_cdm_fallback` hook ever runs. ``stage(cdm)`` is called with each
    candidate CDM; the first attempt uses ``start_cdm`` (or the chooser's ``cdm``, or the first
    device of the pool). When ``stage`` raises — a CDM rejection — the next CDM of the same system
    loads, the chooser's ``cdm`` follows it, and ``stage`` is retried. ``DownloadCancelled``
    propagates without a fallback. When no CDM of the system is left, the last rejection propagates
    and the run cancels: a CDM rejection is the one error the stage tolerates. Returns ``stage``'s
    result for the CDM that licensed.
    """
    from unshackle.core.cdm.detect import is_playready_cdm, is_widevine_cdm
    from unshackle.core.constants import DOWNLOAD_CANCELLED, DownloadCancelled
    from unshackle.core.utilities import log_event

    if drm_system == "playready":
        names, is_system, system_name = playready_device_names(), is_playready_cdm, "PlayReady"
    elif drm_system == "widevine":
        names, is_system, system_name = widevine_device_names(), is_widevine_cdm, "Widevine"
    else:
        raise ValueError(f"unknown DRM system {drm_system!r} for a CDM stage fallback")

    tried: set[str] = set()
    current = start_cdm
    if current is None and chooser is not None:
        current = getattr(chooser, "cdm", None)
    if current is None and names:
        first = _load_next_cdm(names, tried, is_system, system_name)
        if first is not None:
            current = first[1]
    current_name = _device_name(current) if current is not None else ""
    if current_name:
        tried.add(current_name)
    start_device = current  # the device the stage starts with; the fallback skips it when loading the next

    attempts = 0
    while True:
        attempts += 1
        try:
            result = stage(current)
            if attempts > 1:
                log.info(f"{system_name} stage licensed from CDM after {attempts} attempt(s)")
                log_event(
                    f"{system_name.lower()}_cdm_stage_fallback_success",
                    level="INFO",
                    message=f"{system_name} stage licensed from CDM after {attempts} attempt(s)",
                    drm_type=system_name,
                    attempts=attempts,
                )
            return result
        except DownloadCancelled:
            raise
        except Exception as e:
            if DOWNLOAD_CANCELLED.is_set():
                raise DownloadCancelled() from e
            reason = f"{type(e).__name__}: {e}"
            nxt = _load_next_cdm(
                names, tried, is_system, system_name, skip=lambda cdm: _same_cdm_device(start_device, cdm)
            )
            if nxt is None:
                log.error(
                    f"{system_name} CDM was rejected at the stage and no other {system_name} CDM is available: {reason}"
                )
                log_event(
                    f"{system_name.lower()}_cdm_stage_fallback_exhausted",
                    level="ERROR",
                    message=f"Every available {system_name} CDM was rejected at the stage: {reason}",
                    drm_type=system_name,
                    attempts=attempts,
                )
                raise
            name, cdm = nxt
            log.warning(
                f"{system_name} CDM was rejected at the stage ({reason}); trying the next {system_name} CDM {name}"
            )
            log_event(
                f"{system_name.lower()}_cdm_stage_fallback",
                level="WARNING",
                message=f"{system_name} CDM rejected at the stage ({reason}); trying {name}",
                drm_type=system_name,
                rejected=reason,
                next_device=name,
                attempt=attempts,
            )
            current_name, current = name, cdm
            if chooser is not None:
                try:
                    chooser.cdm = current
                except AttributeError:
                    pass  # a chooser that holds no cdm still runs the stage through the fallback


__all__ = (
    "PlayReadyCdmFallback",
    "WidevineCdmFallback",
    "playready_device_names",
    "widevine_device_names",
    "with_cdm_fallback",
    "with_cdm_stage_fallback",
)

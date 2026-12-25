from collections.abc import Callable, Generator
from typing import Any

from .aria2 import aria2
from .requests import (
    default_max_workers,
    format_speed,
    parse_speed_limit,
    requests,
    retries_exhausted,
    set_speed_limit,
)

DOWNLOADERS: dict[str, Callable[..., Generator[dict[str, Any], None, None]]] = {
    "requests": requests,
    "aria2": aria2,
}


def default_downloader() -> Callable[..., Generator[dict[str, Any], None, None]]:
    """The downloader a track uses when the service does not pick one: config.downloader selects it.

    "requests" is the built-in threaded downloader; "aria2" runs aria2c as a subprocess with
    multiple connections per file and resume. An unknown value falls back to "requests".
    """
    from unshackle.core.config import config

    name = getattr(config, "downloader", None) or "requests"
    return DOWNLOADERS.get(name, requests)


__all__ = (
    "requests",
    "aria2",
    "default_downloader",
    "default_max_workers",
    "format_speed",
    "parse_speed_limit",
    "retries_exhausted",
    "set_speed_limit",
)

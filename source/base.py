"""Shared normalized data contract for release sources."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True, slots=True)
class ReleaseSource:
    """Adapter contract consumed by main.py for polling and detail lookup."""

    name: str
    interval: int
    fetch_releases: Callable[[httpx.AsyncClient], Awaitable[list[dict[str, Any]]]]
    fetch_detail: Callable[[httpx.AsyncClient, str], Awaitable[dict[str, Any]]]


# Feed item: {"id", "title", "description"}
# Detail: {"status", "url", "source_name", "size", "downloads", "subtitles", "screenshots"}

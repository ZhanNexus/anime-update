"""Source adapters that normalize feeds and release details for main.py."""

from __future__ import annotations

import os
from importlib import import_module
from pathlib import Path

from .base import ReleaseSource


def load_sources() -> dict[str, ReleaseSource]:
    """Load enabled source adapters from this package's Python modules."""
    enabled = {
        name.strip().lower()
        for name in os.getenv("ENABLED_SOURCES", "anitosho,cijanepoi").split(",")
        if name.strip()
    }
    sources: dict[str, ReleaseSource] = {}

    for module_path in sorted(Path(__file__).parent.glob("*.py")):
        name = module_path.stem
        if name in {"__init__", "base"} or name not in enabled:
            continue
        module = import_module(f"{__name__}.{name}")
        source = module.create_source()
        if source.name != name:
            raise ValueError(f"Source module {name!r} registered as {source.name!r}")
        sources[source.name] = source

    missing = enabled - sources.keys()
    if missing:
        raise ValueError(
            f"Source tidak ditemukan atau tidak diaktifkan: {', '.join(sorted(missing))}"
        )

    if not sources:
        raise ValueError("Minimal satu source harus aktif melalui ENABLED_SOURCES")

    return sources

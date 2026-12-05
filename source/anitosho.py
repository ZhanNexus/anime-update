"""AnimeTosho feed and detail adapter."""

from __future__ import annotations

import re
from collections.abc import Iterator

import httpx
import rssfeed

from .base import ReleaseSource

RSS_URL = "https://feed.animetosho.net/rss2"
JSON_URL = "https://feed.animetosho.net/json"
VIEW_URL = "https://animetosho.net/view/{}"
VIEW_ID_PATTERN = re.compile(r"/view/(\d+)")
LANGUAGE_CODES = {
    "ind": "ID", "may": "MS", "msa": "MS", "eng": "EN", "jpn": "JP",
    "chi": "CN", "zho": "CN", "kor": "KR", "tha": "TH", "vie": "VI",
    "spa": "ES", "fre": "FR", "fra": "FR", "ger": "DE", "deu": "DE",
    "ita": "IT", "por": "PT", "ara": "AR", "rus": "RU", "pol": "PL",
}


def parse_feed(xml_data: bytes) -> list[dict[str, str | None]]:
    feed = rssfeed.parse(xml_data)
    releases = []
    for item in feed["items"]:
        match = VIEW_ID_PATTERN.search(item["url"] or "")
        if match:
            releases.append({
                "id": match.group(1),
                "title": item["title"] or "Unknown",
                "description": item["content"],
            })
    return releases


async def fetch_releases(session: httpx.AsyncClient) -> list[dict[str, str | None]]:
    response = await session.get(RSS_URL)
    response.raise_for_status()
    return parse_feed(response.content)


def _iter_attachments(payload: dict) -> Iterator[dict]:
    yield from payload.get("attachments") or []
    for file in payload.get("files") or []:
        yield from file.get("attachments") or []


def _extract_subtitles(payload: dict) -> dict[str, str]:
    subtitles = {}
    for attachment in _iter_attachments(payload):
        url = attachment.get("url")
        if attachment.get("type") != "subtitle" or not url:
            continue
        info = attachment.get("info") or {}
        code = str(info.get("language_code") or "").lower()
        if code in LANGUAGE_CODES:
            language = LANGUAGE_CODES[code]
        elif code and code != "und":
            language = code.upper()
        else:
            language = info.get("language") or "Unknown"
        subtitles[url] = language
    return subtitles


def _extract_downloads(payload: dict) -> list[tuple[str, str]]:
    downloads = []
    seen = set()
    for file in payload.get("files") or []:
        for host, value in (file.get("links") or {}).items():
            for url in value if isinstance(value, list) else [value]:
                if url and url not in seen:
                    seen.add(url)
                    downloads.append((host, url))
    return downloads


def _extract_screenshots(payload: dict) -> list[str]:
    screenshots = []
    for item in payload.get("screenshots") or []:
        if isinstance(item, dict) and item.get("url"):
            url = item["url"]
            screenshots.append(re.sub(r"\.jpg(\?.*)?$", ".png", url) if ".jpg" in url else url)
        elif isinstance(item, str) and item:
            screenshots.append(item)
    return screenshots


def _format_size(num_bytes: float) -> str:
    size = float(num_bytes)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024:
            return f"{int(size)} B" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TiB"


def _extract_size(payload: dict, description: str | None) -> str:
    total = payload.get("total_size")
    if isinstance(total, (int, float)) and total > 0:
        return _format_size(total)
    match = re.search(r"Total Size:\s*([^<\n]+)", description or "", re.IGNORECASE)
    return match.group(1).strip() if match else "Unknown"


async def fetch_detail(session: httpx.AsyncClient, release_id: str) -> dict:
    response = await session.get(JSON_URL, params={"show": "torrent", "id": release_id})
    response.raise_for_status()
    payload = response.json()

    if payload.get("status") == "skipped" or payload.get("deleted"):
        status = "skipped"
    elif payload.get("status") != "complete":
        status = "pending"
    else:
        status = "complete"

    return {
        "status": status,
        "description": None,
        "url": VIEW_URL.format(release_id),
        "source_name": "AniToSho",
        "size": _extract_size(payload, None),
        "downloads": _extract_downloads(payload),
        "subtitles": _extract_subtitles(payload),
        "screenshots": _extract_screenshots(payload),
    }


def create_source() -> ReleaseSource:
    return ReleaseSource("anitosho", 600, fetch_releases, fetch_detail)

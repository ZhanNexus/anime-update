"""AnimeTosho adapter with TsukiHime RSS fallback."""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator
from html.parser import HTMLParser

import httpx
import rssfeed

from .base import ReleaseSource

logger = logging.getLogger(__name__)

RSS_URL = "https://feed.animetosho.net/rss2"
FALLBACK_RSS_URL = "https://api.tsukihime.org/feed/rss2"
JSON_URL = "https://feed.animetosho.net/json"

VIEW_URL = "https://animetosho.net/view/{}"
VIEW_ID_PATTERN = re.compile(r"/view/(\d+)")

INFOHASH_PATTERN = re.compile(
    r"urn:btih:([a-fA-F0-9]{40}|[a-zA-Z2-7]{32})",
    re.IGNORECASE,
)

LANGUAGE_CODES = {
    "ind": "ID",
    "may": "MS",
    "msa": "MS",
    "eng": "EN",
    "jpn": "JP",
    "chi": "CN",
    "zho": "CN",
    "kor": "KR",
    "tha": "TH",
    "vie": "VI",
    "spa": "ES",
    "fre": "FR",
    "fra": "FR",
    "ger": "DE",
    "deu": "DE",
    "ita": "IT",
    "por": "PT",
    "ara": "AR",
    "rus": "RU",
    "pol": "PL",
}


class _LinkParser(HTMLParser):
    """Extract anchor text and hrefs from HTML."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)

        self.links: list[tuple[str, str]] = []
        self.href: str | None = None
        self.text: list[str] = []

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        if tag == "a":
            self.href = dict(attrs).get("href")
            self.text = []

    def handle_data(self, data: str) -> None:
        if self.href:
            self.text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self.href:
            label = "".join(self.text).strip()

            self.links.append((label, self.href))

            self.href = None
            self.text = []


def _parse_description_links(
    description: str | None,
) -> list[tuple[str, str]]:
    parser = _LinkParser()
    parser.feed(description or "")

    return parser.links


def _extract_infohash(
    description: str | None,
) -> str | None:
    """
    Extract BitTorrent infohash from magnet links.

    Supports:
    - 40-character hexadecimal hashes
    - 32-character Base32 hashes
    """

    for _, url in _parse_description_links(description):
        if not url.startswith("magnet:"):
            continue

        match = INFOHASH_PATTERN.search(url)

        if match:
            return match.group(1).lower()

    # Also support a magnet URI appearing as plain text.
    match = INFOHASH_PATTERN.search(description or "")

    if match:
        return match.group(1).lower()

    return None


# ---------------------------------------------------------------------------
# RSS parsing
# ---------------------------------------------------------------------------


def _parse_items(xml_data: bytes) -> list[dict]:
    feed = rssfeed.parse(xml_data)
    releases = []

    for item in feed["items"]:
        url = item.get("url") or ""
        match = VIEW_ID_PATTERN.search(url)

        if not match:
            continue

        description = item.get("content")

        releases.append(
            {
                "id": match.group(1),
                "title": item.get("title") or "Unknown",
                "description": description,
                "url": url,
                "infohash": _extract_infohash(description),
            }
        )

    return releases


def parse_feed(
    xml_data: bytes,
) -> list[dict[str, str | None]]:
    """Parse AnimeTosho RSS into the adapter's release format."""

    releases = []

    for item in _parse_items(xml_data):
        releases.append(
            {
                "id": item["id"],
                "title": item["title"],
                "description": item["description"],
            }
        )

    return releases


async def _fetch_feed_items(
    session: httpx.AsyncClient,
    feed_url: str,
) -> list[dict]:
    response = await session.get(feed_url)
    response.raise_for_status()

    return _parse_items(response.content)


async def _fetch_feed(
    session: httpx.AsyncClient,
) -> tuple[list[dict], str]:
    """
    Fetch AnimeTosho RSS first.

    If AnimeTosho fails, use TsukiHime RSS.
    """

    for feed_url in (RSS_URL, FALLBACK_RSS_URL):
        try:
            releases = await _fetch_feed_items(
                session,
                feed_url,
            )

            logger.info(
                "Fetched %d releases from %s",
                len(releases),
                feed_url,
            )

            return releases, feed_url

        except Exception:
            logger.warning(
                "RSS feed failed: %s",
                feed_url,
                exc_info=True,
            )

    raise RuntimeError("Both AnimeTosho and TsukiHime RSS feeds failed")


async def fetch_releases(
    session: httpx.AsyncClient,
) -> list[dict[str, str | None]]:
    releases, feed_url = await _fetch_feed(session)

    if feed_url == FALLBACK_RSS_URL:
        logger.warning("AnimeTosho is unavailable; using TsukiHime RSS")

    # Preserve the original ReleaseSource output structure.
    return [
        {
            "id": release["id"],
            "title": release["title"],
            "description": release["description"],
        }
        for release in releases
    ]


async def _find_release_by_id(
    session: httpx.AsyncClient,
    release_id: str,
) -> tuple[dict | None, str | None]:
    """
    Find a release by its site-specific ID.

    The ID may belong to AnimeTosho or TsukiHime.
    """

    for feed_url in (RSS_URL, FALLBACK_RSS_URL):
        try:
            releases = await _fetch_feed_items(
                session,
                feed_url,
            )

            for release in releases:
                if release["id"] == release_id:
                    return release, feed_url

        except Exception:
            logger.warning(
                "Could not search feed %s",
                feed_url,
                exc_info=True,
            )

    return None, None


async def _find_release_by_infohash(
    session: httpx.AsyncClient,
    infohash: str,
    feed_url: str,
) -> dict | None:
    """
    Find the equivalent release in another feed using infohash.

    This is the cross-site matching mechanism.
    """

    releases = await _fetch_feed_items(
        session,
        feed_url,
    )

    for release in releases:
        if release.get("infohash") == infohash:
            return release

    return None


def _iter_attachments(
    payload: dict,
) -> Iterator[dict]:
    yield from payload.get("attachments") or []

    for file in payload.get("files") or []:
        yield from file.get("attachments") or []


def _extract_subtitles(
    payload: dict,
) -> dict[str, str]:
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


def _extract_downloads(
    payload: dict,
) -> list[tuple[str, str]]:
    downloads = []
    seen = set()

    for file in payload.get("files") or []:
        links = file.get("links") or {}

        for host, value in links.items():
            urls = value if isinstance(value, list) else [value]

            for url in urls:
                if url and url not in seen:
                    seen.add(url)
                    downloads.append((host, url))

    return downloads


def _extract_screenshots(
    payload: dict,
) -> list[str]:
    screenshots = []

    for item in payload.get("screenshots") or []:
        if isinstance(item, dict) and item.get("url"):
            url = item["url"]

            if ".jpg" in url:
                url = re.sub(
                    r"\.jpg(\?.*)?$",
                    ".png",
                    url,
                )

            screenshots.append(url)

        elif isinstance(item, str) and item:
            screenshots.append(item)

    return screenshots


def _format_size(
    num_bytes: float,
) -> str:
    size = float(num_bytes)

    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024:
            if unit == "B":
                return f"{int(size)} B"

            return f"{size:.1f} {unit}"

        size /= 1024

    return f"{size:.1f} TiB"


def _extract_size(
    payload: dict,
    description: str | None,
) -> str:
    total = payload.get("total_size")

    if isinstance(total, (int, float)) and total > 0:
        return _format_size(total)

    match = re.search(
        r"Total Size:\s*([^<\n]+)",
        description or "",
        re.IGNORECASE,
    )

    return match.group(1).strip() if match else "Unknown"


async def _fetch_anitosho_detail(
    session: httpx.AsyncClient,
    release_id: str,
) -> dict:
    """Fetch detail from AnimeTosho JSON API."""

    response = await session.get(
        JSON_URL,
        params={
            "show": "torrent",
            "id": release_id,
        },
    )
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


def _extract_feed_downloads(
    description: str | None,
) -> list[tuple[str, str]]:
    downloads = []
    seen = set()

    for label, url in _parse_description_links(description):
        if not url or url in seen:
            continue

        label_lower = label.lower()

        if label_lower in {"torrent", "magnet", "nzb"} or url.startswith("magnet:"):
            seen.add(url)
            downloads.append((label or "Download", url))

    return downloads


def _extract_feed_size(
    description: str | None,
) -> str:
    text = description or ""

    patterns = (
        r"Total Size:\s*([^<\n]+)",
        r"Total Size</strong>\s*:\s*([^<\n]+)",
    )

    for pattern in patterns:
        match = re.search(
            pattern,
            text,
            re.IGNORECASE,
        )

        if match:
            return match.group(1).strip()

    return "Unknown"


async def _fetch_tsukihime_detail(
    session: httpx.AsyncClient,
    release: dict,
) -> dict:
    """Build detail data from a TsukiHime RSS item."""

    description = release.get("description")

    return {
        "status": "complete",
        "description": description,
        "url": release.get("url") or VIEW_URL.format(release["id"]),
        "source_name": "TsukiHime",
        "size": _extract_feed_size(description),
        "downloads": _extract_feed_downloads(description),
        "subtitles": {},
        "screenshots": [],
    }


async def fetch_detail(
    session: httpx.AsyncClient,
    release_id: str,
) -> dict:
    """
    Fetch detail with AnimeTosho primary and TsukiHime fallback.

    Release IDs are site-specific.
    Matching across sites is done using BitTorrent infohash.
    """
    release, source_feed = await _find_release_by_id(
        session,
        release_id,
    )

    if not release:
        raise RuntimeError(f"Release {release_id} not found in either RSS feed")

    infohash = release.get("infohash")

    anitosho_release = None
    tsukihime_release = None

    try:
        if source_feed == RSS_URL:
            anitosho_release = release

        elif infohash:
            anitosho_release = await _find_release_by_infohash(
                session,
                infohash,
                RSS_URL,
            )

    except Exception:
        logger.warning(
            "Could not find matching AnimeTosho release",
            exc_info=True,
        )

    try:
        if source_feed == FALLBACK_RSS_URL:
            tsukihime_release = release

        elif infohash:
            tsukihime_release = await _find_release_by_infohash(
                session,
                infohash,
                FALLBACK_RSS_URL,
            )

    except Exception:
        logger.warning(
            "Could not find matching TsukiHime release",
            exc_info=True,
        )

    if anitosho_release:
        try:
            detail = await _fetch_anitosho_detail(
                session,
                anitosho_release["id"],
            )

            if detail["status"] == "complete":
                return detail

            logger.warning(
                "AnimeTosho detail status is %s; trying TsukiHime",
                detail["status"],
            )

        except Exception:
            logger.warning(
                "AnimeTosho JSON detail failed; trying TsukiHime RSS",
                exc_info=True,
            )

    if tsukihime_release:
        return await _fetch_tsukihime_detail(
            session,
            tsukihime_release,
        )

    if source_feed == FALLBACK_RSS_URL:
        return await _fetch_tsukihime_detail(
            session,
            release,
        )

    raise RuntimeError(f"Could not fetch detail for release {release_id}")


def create_source() -> ReleaseSource:
    return ReleaseSource(
        "anitosho",
        600,
        fetch_releases,
        fetch_detail,
    )

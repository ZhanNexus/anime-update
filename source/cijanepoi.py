"""CijaNepoi blog feed and detail adapter."""

from __future__ import annotations

import re
from urllib.parse import urljoin

import httpx
from bs4 import BeautifulSoup, Tag

from .base import ReleaseSource

BASE_URL = "https://cijanepoi.blogspot.com/"
TIMEOUT = 20.0


def _get_soup(html: str) -> BeautifulSoup:
    return BeautifulSoup(html, "html.parser")


def _clean_text(node: Tag | None) -> str:
    return node.get_text(" ", strip=True) if node else ""


async def fetch_releases(session: httpx.AsyncClient) -> list[dict[str, str | None]]:
    response = await session.get(
        f"{BASE_URL}feeds/posts/default",
        params={"alt": "json", "max-results": "30"},
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    data = response.json()
    posts = []
    seen: set[str] = set()

    for entry in data.get("feed", {}).get("entry", []):
        title = (entry.get("title") or {}).get("$t", "").strip()
        detail_url = next(
            (
                link.get("href")
                for link in entry.get("link", [])
                if link.get("rel") == "alternate" and link.get("href")
            ),
            None,
        )
        if not title or not detail_url or detail_url in seen:
            continue

        seen.add(detail_url)
        posts.append(
            {
                "id": detail_url,
                "title": title,
                "description": (entry.get("published") or {}).get("$t", ""),
            }
        )

    return posts


async def fetch_detail(session: httpx.AsyncClient, release_id: str) -> dict:
    response = await session.get(release_id, timeout=TIMEOUT)
    response.raise_for_status()
    soup = _get_soup(response.text)
    title_node = soup.select_one("h1.entry-title")
    date_node = soup.select_one(".post-times .post-date") or soup.select_one(
        ".post-date.published"
    )
    body = soup.select_one("#postBody") or soup.select_one(".post-body")

    downloads: list[tuple[str, str]] = []
    seen: set[str] = set()
    subtitles: dict[str, str] = {}
    resolution_links: dict[str, list[str]] = {}
    if body:
        for text_node in body.find_all(
            string=re.compile(r"\b(\d{3,4})\s*p\b", re.IGNORECASE)
        ):
            resolution_match = re.search(
                r"\b(\d{3,4})\s*p\b", str(text_node), re.IGNORECASE
            )
            if not resolution_match:
                continue
            resolution = f"{resolution_match.group(1)}p"
            container = text_node.parent
            if not isinstance(container, Tag):
                continue
            section = (
                container.parent if isinstance(container.parent, Tag) else container
            )
            while isinstance(section.parent, Tag) and not re.search(
                r"Format\s+Mkv\s*\[\s*\d{3,4}\s*p\s*\]",
                _clean_text(section),
                re.IGNORECASE,
            ):
                section = section.parent
            link_group = section.find_next_sibling()
            if isinstance(link_group, Tag) and not link_group.find("a", href=True):
                link_group = link_group.find_next_sibling()
            anchors = (
                link_group.find_all("a", href=True)
                if isinstance(link_group, Tag)
                else []
            )
            for anchor in anchors:
                url = urljoin(release_id, anchor["href"].strip())
                if url not in seen:
                    seen.add(url)
                    resolution_links.setdefault(resolution, []).append(url)

        for resolution, urls in resolution_links.items():
            downloads.extend((resolution, url) for url in urls)

        for text_node in body.find_all(
            string=re.compile(r"subtitle\s*only", re.IGNORECASE)
        ):
            parent = text_node.parent
            container = parent.parent if parent else None
            search_root = container if isinstance(container, Tag) else body
            anchor = search_root.find("a", href=True)
            if anchor:
                url = urljoin(release_id, anchor["href"].strip())
                if url not in seen:
                    seen.add(url)
                    downloads.append(("Subtitle Indonesia", url))
                subtitles[url] = "Indonesia"
                break

    screenshot = None
    if body:
        screenshot_node = body.select_one("img[src]")
        if screenshot_node:
            screenshot = urljoin(release_id, screenshot_node.get("src", "").strip())
    if not screenshot:
        image_meta = soup.select_one('meta[property="og:image"][content]')
        if image_meta:
            screenshot = image_meta.get("content")

    date = (date_node.get("datetime") or _clean_text(date_node)) if date_node else ""
    title = _clean_text(title_node) or release_id
    if not subtitles:
        subtitles = {release_id: "Indonesia"}
    return {
        "status": "complete",
        "url": release_id,
        "source_name": "CijaNepoi",
        "size": "Unknown",
        "downloads": downloads,
        "subtitles": subtitles,
        "screenshots": [screenshot] if screenshot else [],
        "title": title,
        "date": date,
        "description": date,
    }


def create_source() -> ReleaseSource:
    return ReleaseSource("cijanepoi", 600, fetch_releases, fetch_detail)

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
    response = await session.get(BASE_URL, timeout=TIMEOUT)
    response.raise_for_status()
    soup = _get_soup(response.text)
    posts = []
    seen: set[str] = set()

    for article in soup.select("article.blog-post"):
        title_link = article.select_one("h2.entry-title a[href]")
        if title_link is None:
            continue
        detail_url = urljoin(BASE_URL, title_link.get("href", ""))
        if detail_url in seen:
            continue
        seen.add(detail_url)
        date_node = article.select_one(".post-date")
        date = (date_node.get("datetime") or _clean_text(date_node)) if date_node else ""
        posts.append({"id": detail_url, "title": _clean_text(title_link), "description": date})

    return posts


async def fetch_detail(session: httpx.AsyncClient, release_id: str) -> dict:
    response = await session.get(release_id, timeout=TIMEOUT)
    response.raise_for_status()
    soup = _get_soup(response.text)
    title_node = soup.select_one("h1.entry-title")
    date_node = soup.select_one(".post-times .post-date")
    body = soup.select_one("#postBody") or soup.select_one(".post-body")

    downloads: list[tuple[str, str]] = []
    seen: set[str] = set()
    subtitles: dict[str, str] = {}
    if body:
        for node in body.find_all(["div", "p", "li"]):
            label = _clean_text(node)
            resolution_match = re.search(r"\b(720|1080)\s*[pP]\b", label)
            if not resolution_match:
                continue
            resolution = f"{resolution_match.group(1)}p"
            for anchor in node.find_all("a", href=True):
                url = urljoin(release_id, anchor["href"].strip())
                if url not in seen:
                    seen.add(url)
                    downloads.append((resolution, url))

        for text_node in body.find_all(string=re.compile(r"subtitle\s*only", re.I)):
            parent = text_node.parent
            container = parent.parent if parent else None
            search_root = container if isinstance(container, Tag) else body
            anchor = search_root.find("a", href=True)
            if anchor:
                subtitles[urljoin(release_id, anchor["href"].strip())] = "Unknown"
                break

    date = (date_node.get("datetime") or _clean_text(date_node)) if date_node else ""
    title = _clean_text(title_node)
    if not title:
        title = release_id
    return {
        "status": "complete",
        "url": release_id,
        "source_name": "CijaNepoi",
        "size": "Unknown",
        "downloads": downloads,
        "subtitles": subtitles,
        "screenshots": [],
        "title": title,
        "date": date,
        "description": date,
    }


def create_source() -> ReleaseSource:
    return ReleaseSource("cijanepoi", 600, fetch_releases, fetch_detail)

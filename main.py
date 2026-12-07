"""AnimeTosho -> WhatsApp Channel release announcer.

Alur singkat:
  RSS watcher   -> cocokkan judul dengan langganan (regex) -> tandai 'pending'
  Pending check -> tunggu AnimeTosho 'complete' -> buat paste Rentry -> kirim

Status rilis:
  ignored  : tidak cocok langganan (atau baseline awal)
  pending  : cocok, menunggu semua link DDL siap
  sending  : sedang dikirim ke WhatsApp
  sent     : sudah terkirim
  skipped  : dilewati AnimeTosho / dihapus
  no_ddl   : complete tapi tanpa link download
  expired  : pending terlalu lama
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import re
import secrets
import sqlite3
from collections.abc import Iterator
from dataclasses import dataclass

import httpx
from dotenv import find_dotenv, load_dotenv
from neonize import extract_text
from neonize.aioze.client import NewAClient
from neonize.aioze.events import ConnectedEv, MessageEv
from neonize.ext.interactive_message import ButtonMessage
from neonize.utils import build_jid
from rentry_client import RentryClient

from source import load_sources

# =========================================================
# CONFIG
# =========================================================

load_dotenv(find_dotenv())

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("anime-bot")

RENTRY_BASE_URL = os.getenv("BASE_PROTOCOL", "https://") + os.getenv(
    "BASE_URL", "rentry.co"
)
rentry = RentryClient(RENTRY_BASE_URL)

DDL_INTERVAL = 300
PENDING_EXPIRE_DAYS = 3
MAX_ALBUM_IMAGES = 10
REQUEST_GAP = 1.0

# Batas waktu (detik) agar satu operasi macet tidak menahan bot selamanya.
HTTP_TIMEOUT = 60
IMAGE_TIMEOUT = 30
RENTRY_TIMEOUT = 60
SEND_TIMEOUT = 180

SESSION_DB = "db.sqlite3"
DB_PATH = os.getenv("APP_DB", "releases.sqlite3")

TARGET_CH_ID = os.getenv("TARGET_CH_ID")
OWNER_NUMBER = re.sub(r"\D", "", os.getenv("OWNER_NUMBER", ""))

SUBSCRIPTIONS_FILE = os.getenv("SUBSCRIPTIONS_FILE", "subscriptions.json")

REGEX_PATTERN = os.getenv("RELEASE_REGEX", "")

if not TARGET_CH_ID:
    raise RuntimeError("TARGET_CH_ID belum diatur di .env")

target = build_jid(TARGET_CH_ID.removesuffix("@newsletter"), server="newsletter")

client = NewAClient(SESSION_DB)

process_lock = asyncio.Lock()
background_tasks: set[asyncio.Task] = set()

# Dibuat di main(), dipakai watcher yang dijalankan dari ConnectedEv.
http_session: httpx.AsyncClient | None = None
watchers_started = False
active_sources = {}


# =========================================================
# SUBSCRIPTIONS (file JSON)
# =========================================================

# Format file: {"items": [{"id": "anito-1", "pattern": "..."}]}


@dataclass(slots=True)
class Subscription:
    source: str
    pattern: str
    regex: re.Pattern


subscriptions: dict[str, Subscription] = {}
next_sub_ids = {"anitosho": 1, "cijanepoi": 1}
SOURCE_ID_PREFIXES = {"anitosho": "anito", "cijanepoi": "cija"}
LEGACY_SOURCE = "anitosho"

# Format literal ala JavaScript: /pattern/flags (mis. /^\[ASW\].*/gim).
JS_REGEX_LITERAL = re.compile(r"^/(.+)/([a-z]*)$", re.DOTALL)


def compile_pattern(pattern: str) -> re.Pattern:
    """
    Mendukung regex Python biasa maupun literal /pattern/flags.
    Flag yang dipakai: m (multiline) dan s (dotall). Flag g/u/y
    tidak relevan di Python dan diabaikan. Selalu case-insensitive.
    """
    flags = re.IGNORECASE
    match = JS_REGEX_LITERAL.match(pattern)

    if match and set(match.group(2)) <= set("gimsuy"):
        pattern, js_flags = match.groups()

        if "m" in js_flags:
            flags |= re.MULTILINE
        if "s" in js_flags:
            flags |= re.DOTALL

    return re.compile(pattern, flags)


def save_subscriptions() -> None:
    data = {
        "next_ids": next_sub_ids,
        "items": [
            {"id": sub_id, "pattern": sub.pattern}
            for sub_id, sub in subscriptions.items()
        ],
    }

    tmp_path = f"{SUBSCRIPTIONS_FILE}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, SUBSCRIPTIONS_FILE)


def _subscription_id(source: str, sequence: int) -> str:
    try:
        prefix = SOURCE_ID_PREFIXES[source]
    except KeyError as exc:
        raise ValueError(f"Source langganan tidak dikenal: {source}") from exc
    return f"{prefix}-{sequence}"


def _parse_subscription_id(subscription_id: str) -> tuple[str, str] | None:
    prefix, separator, sequence = subscription_id.partition("-")
    if not separator or not sequence.isdigit():
        return None
    source = next(
        (
            name
            for name, known_prefix in SOURCE_ID_PREFIXES.items()
            if known_prefix == prefix.lower()
        ),
        None,
    )
    return (source, sequence) if source else None


def _add_subscription(
    source: str,
    pattern: str,
    regex: re.Pattern,
    sub_id: str | None = None,
) -> str:
    if source not in SOURCE_ID_PREFIXES:
        raise ValueError(f"Source langganan tidak dikenal: {source}")
    if sub_id is None:
        sub_id = _subscription_id(source, next_sub_ids.setdefault(source, 1))
    parsed = _parse_subscription_id(sub_id)
    if not parsed or parsed[0] != source:
        raise ValueError(f"ID langganan tidak cocok dengan source {source}: {sub_id}")

    sequence = int(parsed[1])
    subscriptions[sub_id] = Subscription(source, pattern, regex)
    next_sub_ids[source] = max(next_sub_ids.setdefault(source, 1), sequence + 1)
    return sub_id


def load_subscriptions() -> None:
    subscriptions.clear()
    next_sub_ids.clear()
    next_sub_ids.update({"anitosho": 1, "cijanepoi": 1})

    if not os.path.exists(SUBSCRIPTIONS_FILE):
        if REGEX_PATTERN:
            try:
                _add_subscription(
                    LEGACY_SOURCE, REGEX_PATTERN, compile_pattern(REGEX_PATTERN)
                )
                save_subscriptions()
            except (re.error, ValueError) as exc:
                log.error("RELEASE_REGEX tidak valid: %r (%s)", REGEX_PATTERN, exc)
        return

    try:
        with open(SUBSCRIPTIONS_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as exc:
        log.error("Gagal membaca %s: %r", SUBSCRIPTIONS_FILE, exc)
        return

    migrated = False
    if isinstance(data, list):
        entries = [
            {"id": None, "source": LEGACY_SOURCE, "pattern": pattern}
            for pattern in data
        ]
        migrated = True
    elif "sources" in data:
        entries = []
        for source, source_data in data.get("sources", {}).items():
            for item in source_data.get("items", []):
                old_id = item.get("id")
                if isinstance(old_id, int) or (
                    isinstance(old_id, str) and old_id.isdigit()
                ):
                    old_id = _subscription_id(source, int(old_id))
                entries.append({**item, "id": old_id, "source": source})
                if isinstance(old_id, str):
                    parsed = _parse_subscription_id(old_id)
                    if parsed:
                        next_sub_ids[parsed[0]] = max(
                            next_sub_ids[parsed[0]], int(parsed[1]) + 1
                        )
        migrated = True
    elif "items" in data:
        entries = []
        for item in data.get("items", []):
            old_id = item.get("id")
            source = LEGACY_SOURCE
            if isinstance(old_id, str) and _parse_subscription_id(old_id):
                source = _parse_subscription_id(old_id)[0]
            elif isinstance(old_id, int) or (
                isinstance(old_id, str) and old_id.isdigit()
            ):
                old_id = _subscription_id(source, int(old_id))
            entries.append({**item, "id": old_id, "source": source})
        old_next = data.get("next_id", 1)
        if isinstance(old_next, int) and old_next > 1:
            next_sub_ids[LEGACY_SOURCE] = old_next
        if isinstance(data.get("next_ids"), dict):
            next_sub_ids.update(data["next_ids"])
        migrated = True
    else:
        entries = []
        migrated = True

    for item in entries:
        source = item.get("source", LEGACY_SOURCE)
        pattern = item.get("pattern", "")
        try:
            _add_subscription(source, pattern, compile_pattern(pattern), item.get("id"))
        except (re.error, TypeError, ValueError) as exc:
            log.warning("Langganan dilewati (%s, %r): %s", source, pattern, exc)

    if migrated:
        save_subscriptions()

    counts = {
        source: sum(1 for sub in subscriptions.values() if sub.source == source)
        for source in SOURCE_ID_PREFIXES
    }
    log.info("Jumlah langganan per source: %s", counts)


def is_subscribed(source: str, title: str) -> bool:
    return any(
        sub.source == source and sub.regex.search(title)
        for sub in subscriptions.values()
    )


def parse_source_argument(
    arg: str, default: str | None = None
) -> tuple[str | None, str]:
    """Accept --<source> either before or after a regex with spaces."""
    parts = arg.strip().split()
    if not parts:
        return default, ""

    source_flags = {f"--{name}": name for name in SOURCE_ID_PREFIXES}
    selected_source = default
    seen_sources = set()
    pattern_parts = []
    for part in parts:
        flag = part.lower()
        if flag in source_flags:
            source = source_flags[flag]
            if source in seen_sources:
                return None, ""
            selected_source = source
            seen_sources.add(source)
        elif flag.startswith("--"):
            return None, ""
        else:
            pattern_parts.append(part)

    return selected_source, " ".join(pattern_parts)


def find_subscription_id(source: str, pattern: str) -> str | None:
    for subscription_id, sub in subscriptions.items():
        if sub.source == source and sub.pattern == pattern:
            return subscription_id
    return None


def subscribe(source: str, pattern: str) -> str:
    existing = find_subscription_id(source, pattern)
    if existing is not None:
        return f"Regex sudah terdaftar di {source} dengan ID {existing}."
    try:
        regex = compile_pattern(pattern)
        sub_id = _add_subscription(source, pattern, regex)
    except (re.error, ValueError) as exc:
        return f"Regex tidak valid atau source tidak dikenal: {exc}"

    try:
        save_subscriptions()
        promote_matching_ignored(source)
    except (OSError, sqlite3.Error) as exc:
        log.exception("[SUB] Gagal menyimpan langganan")
        return f"Subscribe tersimpan di memori, tapi gagal disimpan: {exc}"
    return f"Berhasil subscribe ({source}, ID {sub_id}): {pattern}"


def unsubscribe(arg: str) -> str:
    parsed = _parse_subscription_id(arg.strip())
    if not parsed:
        return (
            "ID tidak valid. Gunakan ID dari /listsubs, misalnya anito-1 atau cija-1."
        )
    source, sequence = parsed
    subscription_id = f"{SOURCE_ID_PREFIXES[source]}-{sequence}"
    sub = subscriptions.pop(subscription_id, None)
    if sub is None:
        return f"Langganan {subscription_id} tidak ditemukan."
    try:
        save_subscriptions()
    except OSError as exc:
        subscriptions[subscription_id] = sub
        log.exception("[SUB] Gagal menyimpan langganan")
        return f"Gagal menyimpan unsubscribe: {exc}"
    return f"Berhasil unsubscribe ({source}, ID {subscription_id}): {sub.pattern}"


def build_listsubs_text() -> str:
    if not subscriptions:
        return (
            "Belum ada langganan.\nGunakan: /subscribe [--anitosho|--cijanepoi] <regex>"
        )
    lines = ["*Daftar langganan:*", ""]
    for subscription_id, sub in subscriptions.items():
        lines.append(f"{subscription_id} [{sub.source}]. {sub.pattern}")
    lines.extend(["", "Hapus: /unsubscribe <id>"])
    return "\n".join(lines)


def build_unsubscribe_menu() -> ButtonMessage:
    """Menu unsubscribe dengan ID global ber-prefix source."""
    menu = (
        ButtonMessage()
        .set_title("Unsubscribe")
        .set_body("Pilih langganan yang ingin dihapus:")
        .set_footer("Atau ketik: /unsubscribe <id>")
        .add_selection("Pilih Langganan")
        .add_section("Daftar regex")
    )
    for subscription_id, sub in subscriptions.items():
        menu.add_row(
            title=f"{subscription_id} ({sub.source})",
            description=sub.pattern
            if len(sub.pattern) <= 72
            else sub.pattern[:69] + "...",
            id=f"/unsubscribe {subscription_id}",
        )
    return menu


# =========================================================
# DATABASE
# =========================================================


@contextlib.contextmanager
def db_connect() -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row

    try:
        with conn:
            yield conn
    finally:
        conn.close()


def init_database() -> None:
    with db_connect() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS releases (
                source       TEXT NOT NULL DEFAULT 'anitosho',
                id           TEXT NOT NULL,
                title        TEXT NOT NULL,
                description  TEXT,
                status       TEXT NOT NULL,
                rentry_url   TEXT,
                created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_checked TIMESTAMP,
                PRIMARY KEY (source, id)
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key   TEXT PRIMARY KEY,
                value TEXT
            )
        """)

        columns = {row["name"] for row in db.execute("PRAGMA table_info(releases)")}

        if "rentry_url" not in columns:
            db.execute("ALTER TABLE releases ADD COLUMN rentry_url TEXT")

        if "source" not in columns:
            db.execute("ALTER TABLE releases RENAME TO releases_legacy")
            db.execute("""
                CREATE TABLE releases (
                    source       TEXT NOT NULL DEFAULT 'anitosho',
                    id           TEXT NOT NULL,
                    title        TEXT NOT NULL,
                    description  TEXT,
                    status       TEXT NOT NULL,
                    rentry_url   TEXT,
                    created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_checked TIMESTAMP,
                    PRIMARY KEY (source, id)
                )
            """)
            db.execute("""
                INSERT INTO releases
                    (source, id, title, description, status, rentry_url, created_at, last_checked)
                SELECT 'anitosho', id, title, description, status, rentry_url, created_at, last_checked
                FROM releases_legacy
            """)
            db.execute("DROP TABLE releases_legacy")

        db.execute("UPDATE releases SET status = 'pending' WHERE status = 'sending'")


def get_setting(key: str) -> str | None:
    with db_connect() as db:
        row = db.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()

    return row["value"] if row else None


def set_setting(key: str, value: str) -> None:
    with db_connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
            (key, value),
        )


def get_release(source: str, release_id: str) -> sqlite3.Row | None:
    with db_connect() as db:
        return db.execute(
            "SELECT * FROM releases WHERE source = ? AND id = ?",
            (source, release_id),
        ).fetchone()


def add_release(
    source: str, release_id: str, title: str, description: str | None, status: str
) -> None:
    with db_connect() as db:
        db.execute(
            """
            INSERT OR IGNORE INTO releases (source, id, title, description, status)
            VALUES (?, ?, ?, ?, ?)
            """,
            (source, release_id, title, description, status),
        )


def update_status(source: str, release_id: str, status: str) -> None:
    with db_connect() as db:
        db.execute(
            """
            UPDATE releases
            SET status = ?, last_checked = CURRENT_TIMESTAMP
            WHERE source = ? AND id = ?
            """,
            (status, source, release_id),
        )


def save_rentry_url(source: str, release_id: str, url: str) -> None:
    with db_connect() as db:
        db.execute(
            "UPDATE releases SET rentry_url = ? WHERE source = ? AND id = ?",
            (url, source, release_id),
        )


def get_pending_releases() -> list[sqlite3.Row]:
    with db_connect() as db:
        return db.execute("""
            SELECT * FROM releases
            WHERE status = 'pending'
            ORDER BY created_at ASC
        """).fetchall()


def expire_old_pending() -> int:
    with db_connect() as db:
        cur = db.execute(
            """
            UPDATE releases
            SET status = 'expired', last_checked = CURRENT_TIMESTAMP
            WHERE status = 'pending'
              AND created_at < datetime('now', ?)
            """,
            (f"-{PENDING_EXPIRE_DAYS} days",),
        )

        return cur.rowcount


def promote_matching_ignored(source: str | None = None) -> int:
    """Promote ignored releases that match subscriptions for their own source."""
    if source and not any(sub.source == source for sub in subscriptions.values()):
        return 0
    if not source and not subscriptions:
        return 0

    with db_connect() as db:
        if source:
            rows = db.execute(
                "SELECT source, id, title FROM releases WHERE status = 'ignored' AND source = ?",
                (source,),
            ).fetchall()
        else:
            rows = db.execute(
                "SELECT source, id, title FROM releases WHERE status = 'ignored'"
            ).fetchall()
        matched = [
            (row["source"], row["id"])
            for row in rows
            if is_subscribed(row["source"], row["title"])
        ]
        if matched:
            db.executemany(
                "UPDATE releases SET status = 'pending' WHERE source = ? AND id = ?",
                matched,
            )
    return len(matched)


# =========================================================
# RENTRY
# =========================================================


def md_cell(text: str) -> str:
    """Escape karakter yang merusak sel tabel Markdown."""
    return str(text).replace("|", r"\|")


def md_url(url: str) -> str:
    """Encode karakter yang memutus sintaks [teks](url)."""
    return url.replace(" ", "%20").replace("(", "%28").replace(")", "%29")


def build_rentry_markdown(
    release: sqlite3.Row,
    payload: dict,
    size: str,
    languages: list[str],
    subtitles: dict[str, str],
    downloads: list[tuple[str, str]],
) -> str:
    source_url = payload.get("url") or ""
    source_name = payload.get("source_name", "AniToSho")
    subs_text = ", ".join(languages) if languages else "-"

    md = [
        f"# {release['title']}",
        "",
        "!!! info Informasi Rilis",
        f"    - **Ukuran:** {size}",
        f"    - **Subtitle:** {subs_text}",
    ]
    if source_url:
        md.append(f"    - **{source_name}:** [{source_url}]({source_url})")

    extra = []

    # if payload.get("torrent_url"):
    # extra.append(f"[Torrent]({md_url(payload['torrent_url'])})")
    # if payload.get("nzb_url"):
    # extra.append(f"[NZB]({md_url(payload['nzb_url'])})")
    if extra:
        md.append(f"    - **Berkas:** {' | '.join(extra)}")

    md += [
        "",
        "---",
        "",
        "## Download Links",
        "",
        "| Host | Link |",
        "| :--- | :--- |",
    ]

    for host, url in downloads:
        md.append(f"| **{md_cell(host)}** | [{md_cell(url)}]({md_url(url)}) |")

    if subtitles:
        md += [
            "",
            "---",
            "",
            "## Subtitle Attachments",
            "",
            "| Bahasa | Link |",
            "| :--- | :--- |",
        ]

        for url, language in subtitles.items():
            md.append(
                f"| **{md_cell(language)}** | [Download Subtitle]({md_url(url)}) |"
            )

    return "\n".join(md)


async def create_rentry_paste(title: str, text: str) -> str:
    """Membuat halaman baru menggunakan RentryClient."""
    result = await asyncio.wait_for(
        asyncio.to_thread(
            rentry.new,
            text=text,
            metadata={
                "PAGE_TITLE": title,
                "OPTION_DISABLE_VIEWS": True,
            },
        ),
        timeout=RENTRY_TIMEOUT,
    )

    if not isinstance(result, dict):
        raise RuntimeError(f"Respons Rentry tidak dikenal: {result!r}")

    if str(result.get("status")) != "200" or not result.get("url"):
        errors = result.get("errors") or result.get("content") or result
        raise RuntimeError(f"Gagal membuat paste Rentry: {errors}")

    return result["url"]


# =========================================================
# MESSAGE BUILDER & SENDER
# =========================================================


def build_message(
    release: sqlite3.Row, size: str, languages: list[str], rentry_url: str
) -> str:
    return "\n".join(
        [
            "*Update Anime*",
            "",
            f"Judul: {release['title']}",
            f"Size: {size}",
            f"Subs: {', '.join(languages) if languages else '-'}",
            "",
            f"Link download: {rentry_url}",
        ]
    )


async def download_images(session: httpx.AsyncClient, urls: list[str]) -> list[bytes]:
    """
    Unduh screenshot sendiri dengan timeout. neonize mengunduh URL memakai
    httpx tanpa timeout, sehingga server lambat bisa membuat bot macet.
    """
    images = []

    for url in urls[:MAX_ALBUM_IMAGES]:
        try:
            response = await session.get(url, timeout=IMAGE_TIMEOUT)
            response.raise_for_status()
            images.append(response.content)
        except httpx.HTTPError as exc:
            log.warning("[SEND] Screenshot gagal diunduh %s: %r", url, exc)

    return images


async def send_announcement(
    client: NewAClient,
    session: httpx.AsyncClient,
    message: str,
    screenshots: list[str],
) -> None:
    """Kirim album bila ada screenshot; jika gagal, kirim teks saja."""
    images = await download_images(session, screenshots) if screenshots else []

    if images:
        try:
            await asyncio.wait_for(
                client.send_album(target, images, caption=message),
                timeout=SEND_TIMEOUT,
            )
            return
        except Exception as exc:
            log.warning("[SEND] Album gagal, fallback ke teks: %r", exc)

    await asyncio.wait_for(client.send_message(target, message), timeout=SEND_TIMEOUT)


# =========================================================
# RELEASE PROCESSOR
# =========================================================


async def process_release(
    client: NewAClient,
    session: httpx.AsyncClient,
    source,
    release_id: str,
) -> None:
    try:
        async with process_lock:
            release = get_release(source.name, release_id)

            if not release or release["status"] != "pending":
                return

            log.info("[CHECK] [%s] %s: %s", source.name, release_id, release["title"])

            payload = await source.fetch_detail(session, release_id)
            if payload["status"] == "pending":
                update_status(source.name, release_id, "pending")
                return
            if payload["status"] == "skipped":
                update_status(source.name, release_id, "skipped")
                return

            downloads = payload["downloads"]
            if not downloads:
                log.info("[NO DDL] [%s] %s", source.name, release_id)
                update_status(source.name, release_id, "no_ddl")
                return

            subtitles = payload["subtitles"]
            screenshots = payload["screenshots"]
            size = payload["size"]
            if (
                payload.get("description") is not None
                and payload["description"] != release["description"]
            ):
                with db_connect() as db:
                    db.execute(
                        "UPDATE releases SET description = ? WHERE source = ? AND id = ?",
                        (payload["description"], source.name, release_id),
                    )
                release = dict(release)
                release["description"] = payload["description"]
            if payload.get("title") and payload["title"] != release["title"]:
                with db_connect() as db:
                    db.execute(
                        "UPDATE releases SET title = ? WHERE source = ? AND id = ?",
                        (payload["title"], source.name, release_id),
                    )
                release = dict(release)
                release["title"] = payload["title"]
            languages = sorted(set(subtitles.values()))

            # Pakai ulang paste lama saat retry.
            rentry_url = release["rentry_url"]

            if not rentry_url:
                rentry_url = await create_rentry_paste(
                    secrets.token_hex(16),
                    build_rentry_markdown(
                        release, payload, size, languages, subtitles, downloads
                    ),
                )
                save_rentry_url(source.name, release_id, rentry_url)

            message = build_message(
                release, size, languages, rentry_url.replace("rentry.co", "zetzz.my.id")
            )

            update_status(source.name, release_id, "sending")

            try:
                await send_announcement(client, session, message, screenshots)
            except Exception:
                update_status(source.name, release_id, "pending")
                raise

            update_status(source.name, release_id, "sent")
            log.info("[SENT] [%s] %s -> %s", source.name, release_id, rentry_url)

    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("[ERROR] Release %s", release_id)


# =========================================================
# RSS WATCHER
# =========================================================


async def rss_watcher(client: NewAClient, session: httpx.AsyncClient, source) -> None:
    log.info("[SOURCE:%s] Watcher started", source.name)
    bootstrap_key = f"{source.name}_bootstrapped"

    while True:
        try:
            releases = await source.fetch_releases(session)

            if get_setting(bootstrap_key) != "1":
                for release in releases:
                    add_release(
                        source.name,
                        release["id"],
                        release["title"],
                        release["description"],
                        "ignored",
                    )

                set_setting(bootstrap_key, "1")
                log.info(
                    "[SOURCE:%s] Baseline selesai: %d rilis lama diabaikan",
                    source.name,
                    len(releases),
                )
            else:
                await handle_new_releases(client, session, source, releases)

            log.info("[SOURCE:%s] Poll selesai", source.name)

        except Exception:
            log.exception("[SOURCE:%s ERROR]", source.name)

        await asyncio.sleep(source.interval)


async def handle_new_releases(
    client: NewAClient,
    session: httpx.AsyncClient,
    source,
    releases: list[dict],
) -> None:
    for item in reversed(releases):
        existing = get_release(source.name, item["id"])

        if existing and existing["status"] != "ignored":
            continue

        if is_subscribed(source.name, item["title"]):
            log.info("[MATCH:%s] %s", source.name, item["title"])

            if existing:
                update_status(source.name, item["id"], "pending")
            else:
                add_release(
                    source.name,
                    item["id"],
                    item["title"],
                    item["description"],
                    "pending",
                )

            await process_release(client, session, source, item["id"])
        elif not existing:
            add_release(
                source.name,
                item["id"],
                item["title"],
                item["description"],
                "ignored",
            )


# =========================================================
# PENDING DDL CHECKER
# =========================================================


async def pending_checker(
    client: NewAClient,
    session: httpx.AsyncClient,
    sources: dict,
) -> None:
    log.info("[DDL] Pending checker started for sources: %s", ", ".join(sources))

    while True:
        try:
            expired = expire_old_pending()
            if expired:
                log.info("[DDL] %d rilis pending kedaluwarsa", expired)

            for row in get_pending_releases():
                source = sources.get(row["source"])
                if source is None:
                    log.error("[DDL] Source tidak terdaftar: %s", row["source"])
                    continue

                await process_release(client, session, source, row["id"])
                await asyncio.sleep(REQUEST_GAP)

        except Exception:
            log.exception("[PENDING ERROR]")

        await asyncio.sleep(DDL_INTERVAL)


# =========================================================
# NEONIZE EVENTS
# =========================================================


def log_errors(handler):
    """
    neonize menjalankan handler via run_coroutine_threadsafe tanpa membaca
    hasilnya, sehingga exception di handler hilang tanpa jejak.
    """

    @functools.wraps(handler)
    async def wrapper(*args, **kwargs):
        try:
            return await handler(*args, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("[HANDLER] %s gagal", handler.__name__)

    return wrapper


@client.event(ConnectedEv)
@log_errors
async def on_connected(client: NewAClient, _: ConnectedEv) -> None:
    global watchers_started

    log.info("[WA] Connected")

    # ConnectedEv muncul lagi setiap reconnect; watcher cukup dijalankan sekali.
    if watchers_started:
        return

    if http_session is None:
        log.error("[WA] HTTP session belum siap, watcher tidak dijalankan")
        return

    watchers_started = True
    sources = active_sources
    for source in sources.values():
        spawn(
            rss_watcher(client, http_session, source), f"source_{source.name}_watcher"
        )
    spawn(pending_checker(client, http_session, sources), "pending_checker")


def get_command_text(msg) -> str:
    """
    Teks biasa via extract_text, atau ID baris dari balasan
    single_select (native flow) / list message lama.
    """
    text = extract_text(msg)

    if text:
        return text

    native = msg.interactiveResponseMessage.nativeFlowResponseMessage

    if native.paramsJSON:
        try:
            return str(json.loads(native.paramsJSON).get("id", ""))
        except ValueError, AttributeError:
            return ""

    return msg.listResponseMessage.singleSelectReply.selectedRowID


def is_owner(source) -> bool:
    sender = source.Sender

    if sender.Server == "s.whatsapp.net":
        return sender.User == OWNER_NUMBER

    if sender.Server == "lid":
        return source.SenderAlt.User == OWNER_NUMBER

    return False


async def send_unsubscribe_menu(client: NewAClient, chat) -> None:
    if not subscriptions:
        await client.send_message(chat, build_listsubs_text())
        return

    try:
        await client.send_interactive_message(chat, build_unsubscribe_menu())
    except Exception as exc:
        log.warning("[SUB] Gagal kirim menu interaktif: %r", exc)
        await client.send_message(chat, build_listsubs_text())


@client.event(MessageEv)
@log_errors
async def on_message(client: NewAClient, message: MessageEv) -> None:
    if not OWNER_NUMBER:
        return

    source = message.Info.MessageSource

    if not is_owner(source):
        return

    # Regex boleh mengandung spasi, jadi hanya dipecah sekali.
    parts = get_command_text(message.Message).strip().split(maxsplit=1)

    if not parts:
        return

    command = parts[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""
    chat = source.Chat

    match command:
        case "#ping":
            await client.send_message(chat, "Haii")

        case "/subscribe":
            source_name, pattern = parse_source_argument(arg, default=LEGACY_SOURCE)
            if source_name is None:
                reply = "Source tidak valid. Gunakan --anitosho atau --cijanepoi, di awal atau akhir regex."
            elif not pattern:
                reply = "Gunakan: /subscribe [--anitosho|--cijanepoi] <regex>"
            else:
                reply = subscribe(source_name, pattern)
            await client.send_message(chat, reply)

        case "/unsubscribe":
            if arg:
                await client.send_message(chat, unsubscribe(arg))
            else:
                await send_unsubscribe_menu(client, chat)

        case "/listsubs":
            await client.send_message(chat, build_listsubs_text())


# =========================================================
# MAIN
# =========================================================


def _on_task_done(task: asyncio.Task) -> None:
    background_tasks.discard(task)

    if task.cancelled():
        log.warning("[TASK] %s dibatalkan", task.get_name())
        return

    exc = task.exception()

    if exc is not None:
        log.error("[TASK] %s berhenti karena error", task.get_name(), exc_info=exc)
    else:
        log.warning("[TASK] %s selesai (tidak seharusnya)", task.get_name())


def spawn(coro, name: str) -> asyncio.Task:
    task = asyncio.create_task(coro, name=name)
    background_tasks.add(task)
    task.add_done_callback(_on_task_done)
    return task


async def main() -> None:
    global http_session, active_sources

    init_database()
    load_subscriptions()

    try:
        promoted = promote_matching_ignored()
        if promoted:
            log.info("%d rilis lama yang cocok dijadwalkan ulang", promoted)
    except sqlite3.Error:
        log.exception("[DB] Gagal menjadwalkan ulang rilis lama")

    active_sources = load_sources()
    log.info("[SOURCE] Aktif: %s", ", ".join(active_sources.keys()))

    async with httpx.AsyncClient(
        timeout=HTTP_TIMEOUT,
        follow_redirects=True,
        headers={"User-Agent": "AnimeRSSWatcher/1.0"},
    ) as session:
        http_session = session

        log.info("[BOT] Connecting...")
        await client.connect()
        await client.idle()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("[BOT] Stopped")
    except Exception:
        log.exception("[BOT] Berhenti karena error fatal")
        raise

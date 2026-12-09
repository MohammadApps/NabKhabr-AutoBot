#!/usr/bin/env python3
"""NabKhabr: scheduled Telegram news publisher for GitHub Actions.

Each scheduled run long-polls Telegram commands while its bounded job window
is active, and may publish up to twenty fresh items (200/hour rolling cap).
Durable state is stored
in state.json and committed by the workflow after the script exits. GitHub
Actions still has idle gaps between scheduled workflow runs; this is not a
permanently-running host.
"""
from __future__ import annotations

import calendar
import html
import ipaddress
import json
import logging
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import feedparser
import requests

ROOT = Path(__file__).resolve().parent
STATE_PATH = ROOT / "state.json"

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip() or "@nabkhabr"
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()

# Posting guardrails. The existing workflow runs ten times per hour (every six
# minutes), so twenty posts per run is the theoretical ceiling of 200/hour.
POSTS_PER_HOUR = 200
MAX_POSTS_PER_RUN = 20
MAX_POSTED_URLS_TO_KEEP = 3000
MAX_FEED_AGE_HOURS = 72
MAX_ITEMS_PER_FEED = 35
HTTP_TIMEOUT = (8, 20)
RSS_HTTP_TIMEOUT = (3, 6)
TELEGRAM_API = "https://api.telegram.org"
CHANNEL_URL = "https://t.me/Nabkhabr"
POST_DELAY_SECONDS = 1
MAX_IMAGE_URL_LENGTH = 2048

# The workflow YAML currently has a five-minute job timeout and launches every
# six minutes. Leave time for checkout/dependency installation and state commit.
RUN_WINDOW_SECONDS = 235
COMMAND_POLL_TIMEOUT_SECONDS = 3
RSS_REFRESH_SECONDS = 45

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; NabKhabrNewsBot/3.1; +https://t.me/Nabkhabr)"
}

# These Persian feeds were reachable in the previous diagnostic run.
# Zoomit was removed because its old RSS endpoint returned HTTP 404.
RSS_FEEDS: tuple[tuple[str, str], ...] = (
    ("https://www.digiato.com/feed", "دیجیاتو"),
    ("https://www.isna.ir/rss", "ایسنا"),
    (
        "https://news.google.com/rss/search?q=%D9%81%D9%86%D8%A7%D9%88%D8%B1%DB%8C+OR+%D9%87%D9%88%D8%B4+%D9%85%D8%B5%D9%86%D9%88%D8%B9%DB%8C+OR+%D8%A7%DB%8C%D9%86%D8%AA%D8%B1%D9%86%D8%AA+OR+%D8%A7%D9%82%D8%AA%D8%B5%D8%A7%D8%AF+OR+%D8%A7%DB%8C%D8%B1%D8%A7%D9%86+OR+%D8%B1%D9%88%D8%A7%D9%86%D8%B4%D9%86%D8%A7%D8%B3%DB%8C+OR+%D9%BE%DA%98%D9%88%D9%87%D8%B4+%D8%B9%D9%84%D9%85%DB%8C+OR+%DA%A9%D8%B4%D9%81+%D8%B9%D9%84%D9%85%DB%8C&hl=fa&gl=IR&ceid=IR:fa",
        "گوگل‌نیوز",
    ),
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("nabkhabr")


def default_state() -> dict[str, Any]:
    return {
        "auto_mode": True,
        "update_offset": 0,
        "posted_urls": [],
        "posted_timestamps": [],
    }


def load_state() -> dict[str, Any]:
    try:
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        log.warning("state.json پیدا نشد یا خراب بود؛ وضعیت اولیه ساخته می‌شود.")
        return default_state()

    state = default_state()
    if isinstance(data, dict):
        state.update(data)
    if not isinstance(state.get("posted_urls"), list):
        state["posted_urls"] = []
    if not isinstance(state.get("posted_timestamps"), list):
        state["posted_timestamps"] = []
    state["auto_mode"] = bool(state.get("auto_mode", True))
    try:
        state["update_offset"] = max(0, int(state.get("update_offset", 0)))
    except (TypeError, ValueError):
        state["update_offset"] = 0
    return state


def save_state(state: dict[str, Any]) -> None:
    """Atomic write; workflow commits this file after this process exits."""
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(STATE_PATH)


def clean_text(value: Any) -> str:
    text = str(value or "")
    text = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", text)
    text = re.sub(r"(?s)<[^>]*>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"[\u200b\u200d\ufeff]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def canonical_url(value: str) -> str:
    try:
        parts = urlsplit((value or "").strip())
        if parts.scheme.lower() not in {"http", "https"} or not parts.netloc:
            return ""
        query = [
            (key, val)
            for key, val in parse_qsl(parts.query, keep_blank_values=True)
            if not key.lower().startswith("utm_")
            and key.lower() not in {"fbclid", "gclid", "mc_cid", "mc_eid", "ref"}
        ]
        return urlunsplit(
            (parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"), urlencode(query), "")
        )
    except (TypeError, ValueError):
        return ""


def telegram_call(method: str, payload: dict[str, Any] | None = None) -> Any | None:
    """Call Telegram without ever logging its token-bearing URL."""
    if not BOT_TOKEN:
        log.error("BOT_TOKEN در Secrets تنظیم نشده است.")
        return None

    url = f"{TELEGRAM_API}/bot{BOT_TOKEN}/{method}"
    attempts = 1 if method == "getUpdates" else 3
    request_timeout = HTTP_TIMEOUT
    if method == "getUpdates":
        try:
            poll_wait = max(0, min(25, int((payload or {}).get("timeout", 0))))
        except (TypeError, ValueError):
            poll_wait = 0
        request_timeout = (5, max(12, poll_wait + 7))

    for attempt in range(attempts):
        try:
            response = requests.post(url, json=payload or {}, timeout=request_timeout)
            try:
                data = response.json()
            except ValueError:
                data = {}
            if not isinstance(data, dict):
                data = {}

            error_code = data.get("error_code", response.status_code)
            if response.status_code == 429 or error_code == 429:
                retry_after = (data.get("parameters") or {}).get("retry_after", 5)
                try:
                    wait_s = min(45, max(1, int(retry_after)))
                except (TypeError, ValueError):
                    wait_s = 5
                if attempt < attempts - 1:
                    log.warning("محدودیت موقت تلگرام؛ %s ثانیه مکث.", wait_s)
                    time.sleep(wait_s)
                    continue
                log.error("تلگرام پس از چند تلاش همچنان محدودیت نرخ اعمال کرد.")
                return None

            if response.status_code != 200 or not data.get("ok"):
                description = clean_text(data.get("description", ""))[:180]
                if error_code == 401:
                    log.error("توکن ربات معتبر نیست؛ BOT_TOKEN را در Secrets بررسی کن.")
                elif error_code in {400, 403}:
                    log.error("Telegram %s failed (%s): %s", method, error_code, description or "درخواست رد شد")
                else:
                    log.error("Telegram %s failed (HTTP %s).", method, response.status_code)
                return None
            return data.get("result")

        except requests.RequestException as exc:
            if attempt < attempts - 1:
                log.warning("خطای ارتباط با تلگرام (%s)؛ تلاش دوباره.", type(exc).__name__)
                time.sleep(2 + attempt * 2)
            else:
                log.error("ارتباط با تلگرام برقرار نشد (%s).", type(exc).__name__)
    return None


def send_text(chat_id: str | int, text: str, parse_mode: str | None = None) -> bool:
    payload: dict[str, Any] = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    result = telegram_call("sendMessage", payload)
    return result is not None


def already_posted(state: dict[str, Any], url: str) -> bool:
    return url in set(state.get("posted_urls", []))


def fetch_news(state: dict[str, Any]) -> list[dict[str, Any]]:
    posted = set(state.get("posted_urls", []))
    items: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    seen_titles: set[str] = set()
    now = time.time()

    for feed_url, source in RSS_FEEDS:
        try:
            response = requests.get(feed_url, headers=HEADERS, timeout=RSS_HTTP_TIMEOUT)
            response.raise_for_status()
            parsed = feedparser.parse(response.content)
            if not parsed.entries:
                log.warning("RSS %s: خبر قابل‌خواندن پیدا نشد.", source)
                continue

            accepted = 0
            for entry in parsed.entries[:MAX_ITEMS_PER_FEED]:
                title = clean_text(entry.get("title", ""))
                link = canonical_url(entry.get("link", ""))
                raw_summary = entry.get("summary", "") or entry.get("description", "")
                if not raw_summary and entry.get("content"):
                    raw_summary = " ".join(
                        str(part.get("value", ""))
                        for part in entry.get("content", [])
                        if isinstance(part, dict)
                    )
                summary = clean_text(raw_summary)
                media = extract_media(entry)
                if not title or not link or link in posted or link in seen_urls:
                    continue

                date_struct = entry.get("published_parsed") or entry.get("updated_parsed")
                published_ts = 0
                if date_struct:
                    try:
                        published_ts = calendar.timegm(date_struct)
                    except (OverflowError, TypeError, ValueError):
                        published_ts = 0
                if published_ts and (now - published_ts) > MAX_FEED_AGE_HOURS * 3600:
                    continue

                title_key = re.sub(r"[^\w]+", "", title.casefold())
                if title_key in seen_titles:
                    continue

                seen_urls.add(link)
                seen_titles.add(title_key)
                items.append(
                    {
                        "title": title[:350],
                        "link": link,
                        "summary": summary[:2200],
                        "source": source,
                        "published_ts": published_ts,
                        "media": media,
                    }
                )
                accepted += 1
            log.info("RSS %s: %d خبر تازه پیدا شد.", source, accepted)

        except requests.RequestException as exc:
            log.warning("RSS %s در دسترس نبود (%s).", source, type(exc).__name__)
        except Exception as exc:  # Keep one broken feed from stopping the other feeds.
            log.warning("RSS %s قابل‌پردازش نبود (%s).", source, type(exc).__name__)

    # Prefer newest articles. Entries without dates remain available at the end.
    items.sort(key=lambda item: item["published_ts"], reverse=True)
    log.info("در مجموع %d خبر تازه و غیرتکراری پیدا شد.", len(items))
    return items


def category_for(item: dict[str, Any]) -> str:
    text = f"{item.get('title', '')} {item.get('summary', '')}".casefold()
    # AI is checked first so "هوش مصنوعی" is not misclassified as psychology.
    categories = [
        ("هوش مصنوعی", ("هوش مصنوعی", "artificial intelligence", "chatgpt", "چت‌جی‌پی‌تی", "مدل زبانی", "مدل مولد")),
        ("روان‌شناسی", ("روانشناسی", "روان‌شناسی", "رضایت از زندگی", "معاشرت", "رفتار انسان", "سلامت روان", "ذهن انسان", "باهوش", "تنهایی")),
        ("علم و پژوهش", ("دانشمند", "پژوهش", "تحقیق", "مطالعه", "محقق", "آزمایشگاه", "کشف علمی", "فضا", "ناسا", "علمی")),
        ("فناوری", ("فناوری", "تکنولوژی", "گوشی", "موبایل", "نرم‌افزار", "سخت‌افزار", "اینترنت", "اپلیکیشن", "چیپ", "پردازنده")),
        ("اقتصاد", ("اقتصاد", "تورم", "بازار", "بورس", "قیمت", "دلار", "بانک", "سرمایه‌گذاری")),
        ("جهان", ("جهان", "آمریکا", "اروپا", "چین", "روسیه", "انتخابات", "بین‌الملل")),
    ]
    for category, keywords in categories:
        if any(keyword in text for keyword in keywords):
            return category
    return "خبر روز"


def safe_media_url(value: Any) -> str:
    """Accept only public HTTPS media URLs; do not fetch arbitrary local URLs."""
    try:
        url = str(value or "").strip()
        if not url or len(url) > MAX_IMAGE_URL_LENGTH:
            return ""
        parts = urlsplit(url)
        if parts.scheme.lower() != "https" or not parts.hostname or parts.username or parts.password:
            return ""
        host = parts.hostname.rstrip(".").lower()
        if host in {"localhost", "localhost.localdomain"} or host.endswith((".local", ".internal")):
            return ""
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            address = None
        if address is not None and not address.is_global:
            return ""
        return urlunsplit(("https", parts.netloc, parts.path, parts.query, ""))
    except (TypeError, ValueError):
        return ""


def extract_media(entry: Any) -> dict[str, str] | None:
    """Use media explicitly exposed by RSS; do not crawl arbitrary web pages."""
    candidates: list[tuple[str, str]] = []

    def add(url: Any, mime: Any = "") -> None:
        clean_url = safe_media_url(url)
        if clean_url:
            candidates.append((clean_url, str(mime or "").lower().split(";")[0].strip()))

    for media in entry.get("media_content", []) or []:
        if isinstance(media, dict):
            add(media.get("url") or media.get("href"), media.get("type"))
    for media in entry.get("enclosures", []) or []:
        if isinstance(media, dict):
            add(media.get("href") or media.get("url"), media.get("type"))
    for media in entry.get("links", []) or []:
        if isinstance(media, dict) and str(media.get("rel", "")).lower() == "enclosure":
            add(media.get("href") or media.get("url"), media.get("type"))
    for media in entry.get("media_thumbnail", []) or []:
        if isinstance(media, dict):
            add(media.get("url") or media.get("href"), "image/jpeg")

    # Some feeds put the lead image directly in the RSS HTML description.
    for field in ("summary_detail", "description_detail"):
        detail = entry.get(field) or {}
        raw_html = detail.get("value", "") if isinstance(detail, dict) else ""
        pattern = r"(?is)<img\b[^>]*?\b(?:src|data-src)\s*=\s*[\"']([^\"']+)[\"']"
        for match in re.findall(pattern, str(raw_html))[:2]:
            add(html.unescape(match), "image")

    # Prefer MP4 video if a feed declares one; otherwise use its first image.
    for url, mime in candidates:
        path = urlsplit(url).path.lower()
        suffix = path.rsplit(".", 1)[-1] if "." in path else ""
        if mime == "video/mp4" or suffix == "mp4":
            return {"type": "video", "url": url}
    for url, mime in candidates:
        path = urlsplit(url).path.lower()
        suffix = path.rsplit(".", 1)[-1] if "." in path else ""
        if mime == "image/gif" or suffix == "gif":
            return {"type": "animation", "url": url}
        if mime in {"image/jpeg", "image/png", "image/webp"} or suffix in {"jpg", "jpeg", "png", "webp"}:
            return {"type": "photo", "url": url}
    return None


def discover_article_media(article_url: str) -> dict[str, str] | None:
    """Try the article's own Open Graph image/video metadata as a fallback."""
    safe_url = safe_media_url(article_url)
    if not safe_url:
        return None
    try:
        with requests.get(
            safe_url,
            headers=HEADERS,
            timeout=(2, 4),
            allow_redirects=True,
            stream=True,
        ) as response:
            response.raise_for_status()
            content_type = str(response.headers.get("Content-Type", "")).lower()
            if "html" not in content_type:
                return None
            chunks = bytearray()
            for chunk in response.iter_content(chunk_size=64 * 1024):
                if not chunk:
                    continue
                chunks.extend(chunk)
                if len(chunks) >= 512 * 1024:
                    break
            markup = bytes(chunks).decode(response.encoding or "utf-8", errors="replace")
            tags = re.findall(r"(?is)<meta\b[^>]*>", markup)
            metadata: dict[str, str] = {}
            for tag in tags:
                attrs = {
                    key.lower(): html.unescape(value)
                    for key, _, value in re.findall(r"([\w:-]+)\s*=\s*([\"'])(.*?)\2", tag)
                }
                key = (attrs.get("property") or attrs.get("name") or "").lower()
                content = attrs.get("content", "").strip()
                if key and content and key not in metadata:
                    metadata[key] = content
            video_url = metadata.get("og:video:secure_url") or metadata.get("og:video")
            if video_url:
                absolute = safe_media_url(urljoin(response.url, video_url))
                path = urlsplit(absolute).path.lower() if absolute else ""
                if absolute and path.endswith(".mp4"):
                    return {"type": "video", "url": absolute}
            image_url = (
                metadata.get("og:image:secure_url")
                or metadata.get("og:image")
                or metadata.get("twitter:image")
            )
            if image_url:
                absolute = safe_media_url(urljoin(response.url, image_url))
                if absolute:
                    return {"type": "photo", "url": absolute}
    except (requests.RequestException, UnicodeError, ValueError) as exc:
        log.info("تصویر شاخص خبر از صفحهٔ منبع دریافت نشد (%s).", type(exc).__name__)
    return None

def trim_summary(value: str, limit: int = 560) -> str:
    text = clean_text(value)
    if len(text) <= limit:
        return text
    clipped = text[:limit]
    # Prefer ending at a sentence boundary when one is reasonably close.
    boundaries = [clipped.rfind(mark) for mark in (". ", "؟ ", "! ", "؛ ", "… ")]
    boundary = max(boundaries)
    if boundary >= int(limit * 0.55):
        clipped = clipped[: boundary + 1]
    else:
        clipped = clipped.rsplit(" ", 1)[0]
    return clipped.rstrip(" ،؛:.-") + "…"


def published_label(timestamp: int | float) -> str:
    try:
        if not timestamp:
            return ""
        dt = datetime.fromtimestamp(float(timestamp), tz=ZoneInfo("Asia/Tehran"))
        return dt.strftime("%Y/%m/%d  •  %H:%M")
    except (OSError, OverflowError, TypeError, ValueError):
        return ""


def shorten_text(value: str, limit: int) -> str:
    text = clean_text(value)
    if len(text) <= limit:
        return text
    clipped = text[:limit]
    boundaries = [clipped.rfind(mark) for mark in (". ", "؟ ", "! ", "؛ ", "… ")]
    boundary = max(boundaries)
    if boundary >= int(limit * 0.55):
        clipped = clipped[: boundary + 1]
    else:
        clipped = clipped.rsplit(" ", 1)[0]
    return clipped.rstrip(" ،؛:.-") + "…"


def editorial_intro(item: dict[str, Any]) -> str:
    text = f"{item.get('title', '')} {item.get('summary', '')}".casefold()
    if any(word in text for word in ("پژوهش", "تحقیق", "مطالعه", "محقق", "دانشمندان", "یافته‌ها")):
        return "طبق یافته‌های یک پژوهش تازه"
    if category_for(item) == "روان‌شناسی":
        return "نکته‌ای تازه دربارهٔ ذهن و رفتار انسان"
    if category_for(item) == "هوش مصنوعی":
        return "تازه‌ترین تحول در دنیای هوش مصنوعی"
    if category_for(item) == "فناوری":
        return "تازه‌ترین تحول فناوری"
    return "گزارش تازه"


def format_post(
    item: dict[str, Any],
    summary: str | None = None,
    *,
    media_caption: bool = False,
) -> str:
    """Build an editorial Persian post from source-provided facts only."""
    title_limit = 190 if media_caption else 300
    summary_limit = 270 if media_caption else 620
    title = html.escape(shorten_text(item.get("title", "خبر تازه"), title_limit))
    source = html.escape(clean_text(item.get("source", "منبع خبری")))
    link = html.escape(canonical_url(item.get("link", "")), quote=True)
    excerpt = shorten_text(summary if summary is not None else item.get("summary", ""), summary_limit)
    date_text = published_label(item.get("published_ts", 0))
    category = html.escape(category_for(item))
    intro = html.escape(editorial_intro(item))

    body = f"<blockquote>{html.escape(excerpt)}</blockquote>\n\n" if excerpt else ""
    date_line = f"🕒 {html.escape(date_text)}\n" if date_text else ""
    return (
        f"🔴 <b>{intro}</b>  |  <b>{category}</b>\n\n"
        f"📰 <b>{title}</b>\n\n"
        f"{body}"
        f"🗞 منبع: <b>{source}</b>\n"
        f"{date_line}"
        f'🔗 <a href="{link}">جزئیات و متن کامل خبر</a>\n\n'
        "━━━━━━━━━━━━━━━━━━\n"
        f'📣 <a href="{CHANNEL_URL}">ناب‌خبر | خبرهای مهم، روشن و به‌روز</a>'
    )


def send_post(item: dict[str, Any]) -> bool:
    """Send RSS media when available; otherwise use a Telegram link preview."""
    media = item.get("media") or {}
    if not media:
        media = discover_article_media(str(item.get("link", ""))) or {}
    media_type = media.get("type") if isinstance(media, dict) else None
    media_url = safe_media_url(media.get("url")) if isinstance(media, dict) else ""
    methods = {
        "photo": ("sendPhoto", "photo"),
        "video": ("sendVideo", "video"),
        "animation": ("sendAnimation", "animation"),
    }
    if media_type in methods and media_url:
        method, field = methods[media_type]
        caption = format_post(item, media_caption=True)
        result = telegram_call(
            method,
            {
                "chat_id": CHANNEL_ID,
                field: media_url,
                "caption": caption,
                "parse_mode": "HTML",
            },
        )
        if result is not None:
            log.info("رسانهٔ همراه خبر ارسال شد: %s", media_type)
            return True
        log.warning("ارسال رسانه موفق نبود؛ پست متنی با پیش‌نمایش لینک جایگزین می‌شود.")

    return telegram_call(
        "sendMessage",
        {
            "chat_id": CHANNEL_ID,
            "text": format_post(item),
            "parse_mode": "HTML",
            "disable_web_page_preview": False,
        },
    ) is not None

def recent_post_count(state: dict[str, Any], now: float | None = None) -> int:
    now = time.time() if now is None else now
    valid: list[float] = []
    for value in state.get("posted_timestamps", []):
        try:
            stamp = float(value)
        except (TypeError, ValueError):
            continue
        if 0 <= now - stamp < 3600:
            valid.append(stamp)
    state["posted_timestamps"] = valid
    return len(valid)


def post_items(state: dict[str, Any], items: list[dict[str, Any]], count: int) -> int:
    if not CHANNEL_ID:
        log.error("CHANNEL_ID تنظیم نشده است.")
        return 0

    sent = 0
    for item in items:
        if sent >= count:
            break
        if recent_post_count(state) >= POSTS_PER_HOUR:
            log.warning("سقف ۲۰۰ پست در ۶۰ دقیقهٔ اخیر پر شده؛ انتشار متوقف شد.")
            break

        result = send_post(item)
        if not result:
            log.error("ارسال ناموفق بود؛ این خبر به‌عنوان ارسال‌شده ثبت نمی‌شود.")
            break

        state.setdefault("posted_urls", []).append(item["link"])
        state["posted_urls"] = state["posted_urls"][-MAX_POSTED_URLS_TO_KEEP:]
        state.setdefault("posted_timestamps", []).append(time.time())
        sent += 1
        save_state(state)
        log.info("خبر منتشر شد: %s", clean_text(item.get("title", ""))[:100])

        if sent < count:
            time.sleep(POST_DELAY_SECONDS)

    return sent


def command_help() -> str:
    return (
        "🤖 <b>ربات ناب‌خبر فعال است</b>\n\n"
        "/news — انتشار یک خبر تازه\n"
        "/news 3 — انتشار حداکثر ۳ خبر تازه\n"
        "/auto on — روشن‌کردن انتشار خودکار\n"
        "/auto off — خاموش‌کردن انتشار خودکار\n"
        "/status — نمایش وضعیت ربات\n"
        "/whoami — نمایش شناسهٔ عددی حساب شما\n\n"
        "⏱ بررسی فرمان‌ها در زمان فعال‌بودن اجرای GitHub تقریباً هر ۳ ثانیه\n"
        "🖼 عکس/ویدیو: در صورت وجود در RSS یا صفحهٔ منبع، همراه پست می‌آید\n"
        "📊 سقف انتشار: حداکثر ۲۰۰ خبر در هر ۶۰ دقیقه (۲۰ خبر در هر اجرای زمان‌بندی‌شده)\n"
        "ℹ️ این روش اجرای زمان‌بندی‌شده است و بین اجراهای GitHub وقفه دارد؛ ربات ۲۴ساعتهٔ پیوسته نیست."
    )


def handle_update(update: dict[str, Any], state: dict[str, Any]) -> int:
    """Process a private message. Returns a count for a manual /news request."""
    message = update.get("message") or update.get("edited_message")
    if not isinstance(message, dict):
        return 0
    chat = message.get("chat") or {}
    if chat.get("type") != "private":
        return 0

    chat_id = chat.get("id")
    text = (message.get("text") or "").strip()
    if not chat_id or not text.startswith("/"):
        return 0

    parts = text.split()
    command = parts[0].split("@", 1)[0].lower()
    args = parts[1:]

    # /whoami only returns the sender's own identifier. It cannot change settings.
    if command == "/whoami":
        send_text(
            chat_id,
            "شناسهٔ عددی حساب تلگرام شما:\n"
            f"<code>{chat_id}</code>\n\n"
            "این عدد را در GitHub Secrets با نام <code>ADMIN_CHAT_ID</code> ذخیره کن.",
            parse_mode="HTML",
        )
        return 0

    if not ADMIN_CHAT_ID:
        if command in {"/start", "/help"}:
            send_text(chat_id, "برای کنترل خصوصی ربات، ابتدا /whoami را بفرست و عدد دریافتی را در Secret به نام ADMIN_CHAT_ID ثبت کن.")
        return 0

    if str(chat_id) != ADMIN_CHAT_ID:
        send_text(chat_id, "⛔ دسترسی این فرمان فقط برای مدیر ربات فعال است.")
        return 0

    if command in {"/start", "/help"}:
        send_text(chat_id, command_help(), parse_mode="HTML")
    elif command == "/status":
        count = recent_post_count(state)
        total = len(state.get("posted_urls", []))
        send_text(
            chat_id,
            "🤖 <b>وضعیت ناب‌خبر</b>\n"
            f"انتشار خودکار: {'روشن ✅' if state.get('auto_mode', True) else 'خاموش ⛔'}\n"
            f"پست در ۶۰ دقیقهٔ اخیر: {count}/{POSTS_PER_HOUR}\n"
            f"خبرهای ثبت‌شده برای جلوگیری از تکرار: {total}\n"
            "بررسی فرمان‌ها: هنگام اجرای GitHub تقریباً هر ۳ ثانیه\n"
            "میزبانی: اجرای زمان‌بندی‌شده با وقفه بین اجراها",
            parse_mode="HTML",
        )
    elif command == "/auto":
        if not args:
            current = "روشن ✅" if state.get("auto_mode", True) else "خاموش ⛔"
            send_text(chat_id, f"وضعیت انتشار خودکار: {current}\nبرای تغییر: /auto on یا /auto off")
        elif args[0].lower() == "on":
            state["auto_mode"] = True
            send_text(chat_id, "✅ انتشار خودکار ناب‌خبر روشن شد.")
        elif args[0].lower() == "off":
            state["auto_mode"] = False
            send_text(chat_id, "⛔ انتشار خودکار ناب‌خبر خاموش شد.")
        else:
            send_text(chat_id, "دستور درست: /auto on یا /auto off")
    elif command == "/news":
        count = 1
        if args and args[0].isdigit():
            count = max(1, min(MAX_POSTS_PER_RUN, int(args[0])))
        send_text(chat_id, f"🔎 درخواست حداکثر {count} خبر ثبت شد؛ سقف ۲۰۰ پست در ۶۰ دقیقه و محدودیت هر اجرای GitHub رعایت می‌شود.")
        return count
    return 0


def poll_telegram_updates(state: dict[str, Any], timeout: int = COMMAND_POLL_TIMEOUT_SECONDS) -> int:
    """Long-poll Telegram commands during the active GitHub Actions window."""
    try:
        offset = int(state.get("update_offset", 0))
    except (TypeError, ValueError):
        offset = 0

    wait_seconds = max(0, min(25, int(timeout)))
    updates = telegram_call(
        "getUpdates",
        {"offset": offset, "timeout": wait_seconds, "allowed_updates": ["message"]},
    )
    if updates is None:
        return 0

    manual_count = 0
    max_update_id = offset - 1
    for update in updates:
        try:
            update_id = int(update.get("update_id", -1))
        except (AttributeError, TypeError, ValueError):
            continue
        max_update_id = max(max_update_id, update_id)
        try:
            requested = handle_update(update, state)
            # Keep the largest outstanding manual request in this poll batch.
            manual_count = max(manual_count, requested)
        except Exception as exc:
            log.exception("پردازش یک فرمان ناموفق بود (%s).", type(exc).__name__)

    if max_update_id >= offset:
        state["update_offset"] = max_update_id + 1
        save_state(state)
    return manual_count


def validate_channel(bot_id: int) -> bool:
    chat = telegram_call("getChat", {"chat_id": CHANNEL_ID})
    if chat is None:
        log.error("کانال پیدا نشد؛ CHANNEL_ID و عمومی‌بودن کانال را بررسی کن.")
        return False

    member = telegram_call("getChatMember", {"chat_id": CHANNEL_ID, "user_id": bot_id})
    if not isinstance(member, dict):
        log.error("مجوزهای ربات در کانال قابل بررسی نبود.")
        return False

    status = member.get("status")
    can_post = member.get("can_post_messages", status in {"administrator", "creator"})
    if status not in {"administrator", "creator"} or not can_post:
        log.error("ربات باید در کانال ادمین باشد و مجوز Post Messages داشته باشد.")
        return False

    log.info("دسترسی انتشار در کانال تأیید شد: %s", clean_text(chat.get("title", CHANNEL_ID)))
    return True


def main() -> int:
    if not BOT_TOKEN:
        log.error("BOT_TOKEN در GitHub Secrets تنظیم نشده است.")
        return 2
    if not CHANNEL_ID:
        log.error("CHANNEL_ID در GitHub Secrets تنظیم نشده است.")
        return 2

    state = load_state()

    me = telegram_call("getMe")
    if not isinstance(me, dict) or not me.get("id"):
        log.error("ربات تلگرام احراز هویت نشد؛ توکن را بررسی کن.")
        return 3
    log.info("اتصال ربات تأیید شد: @%s", me.get("username", "unknown"))

    if not validate_channel(int(me["id"])):
        return 4

    # getUpdates cannot run while a webhook is configured. Remove it once at
    # startup, preserve queued messages, then long-poll until this job's window
    # ends. The next scheduled Actions run will start a new polling window.
    if telegram_call("deleteWebhook", {"drop_pending_updates": False}) is None:
        log.error("حذف webhook قبلی برای فعال‌شدن دریافت فرمان‌ها ناموفق بود.")
        return 5

    started = time.monotonic()
    deadline = started + max(60, RUN_WINDOW_SECONDS)
    log.info(
        "پنجرهٔ دریافت فرمان‌ها آغاز شد؛ حدود %d ثانیه تا پایان اجرای زمان‌بندی‌شده.",
        int(deadline - started),
    )

    queue: list[dict[str, Any]] = []
    queued_urls: set[str] = set()
    manual_remaining = 0
    sent_this_run = 0
    last_fetch = 0.0
    next_post_at = started

    while time.monotonic() < deadline:
        remaining_seconds = max(0, int(deadline - time.monotonic()))
        poll_wait = min(COMMAND_POLL_TIMEOUT_SECONDS, remaining_seconds)
        manual_request = poll_telegram_updates(state, timeout=poll_wait)
        if manual_request:
            manual_remaining = min(MAX_POSTS_PER_RUN, manual_remaining + manual_request)
            # Manual requests should trigger a fresh feed check immediately.
            last_fetch = 0.0

        now_mono = time.monotonic()
        should_check_feeds = bool(state.get("auto_mode", True)) or manual_remaining > 0
        if (
            should_check_feeds
            and sent_this_run < MAX_POSTS_PER_RUN
            and recent_post_count(state) < POSTS_PER_HOUR
            and (last_fetch == 0.0 or now_mono - last_fetch >= RSS_REFRESH_SECONDS)
        ):
            fetched = fetch_news(state)
            for item in fetched:
                link = str(item.get("link", ""))
                if link and link not in queued_urls and not already_posted(state, link):
                    queue.append(item)
                    queued_urls.add(link)
            last_fetch = time.monotonic()
            if not queue and manual_remaining > 0:
                send_text(ADMIN_CHAT_ID or "", "خبر تازه و منتشرنشده‌ای در منابع فعلی پیدا نشد؛ بعداً دوباره امتحان کن.")
                manual_remaining = 0
            elif not queue:
                log.info("در این نوبت خبر تازه‌ای پیدا نشد؛ انتشار ساختگی انجام نمی‌شود.")

        auto_enabled = bool(state.get("auto_mode", True))
        may_post = auto_enabled or manual_remaining > 0
        hourly_remaining = max(0, POSTS_PER_HOUR - recent_post_count(state))
        run_remaining = max(0, MAX_POSTS_PER_RUN - sent_this_run)
        can_post = may_post and bool(queue) and hourly_remaining > 0 and run_remaining > 0

        if can_post and time.monotonic() >= next_post_at:
            item = queue.pop(0)
            queued_urls.discard(str(item.get("link", "")))
            sent = post_items(state, [item], 1)
            if sent:
                sent_this_run += sent
                if manual_remaining > 0:
                    manual_remaining -= 1
                next_post_at = time.monotonic() + POST_DELAY_SECONDS
            else:
                # Do not spin or mark failed items as published. Keep the job
                # alive for commands and retry with a later feed refresh.
                next_post_at = time.monotonic() + 8
                log.warning("ارسال این خبر موفق نبود؛ در ادامهٔ اجرا دوباره بررسی می‌شود.")

        if sent_this_run >= MAX_POSTS_PER_RUN:
            log.info("سقف این اجرای زمان‌بندی‌شده (%d خبر) تکمیل شد.", MAX_POSTS_PER_RUN)
            # Continue polling commands until the job window closes, but do not
            # publish more news during this same workflow run.
            continue

        if time.monotonic() >= deadline:
            break

    log.info(
        "پایان پنجرهٔ اجرا؛ %d خبر در این اجرا منتشر شد. سقف ساعتی: %d.",
        sent_this_run,
        POSTS_PER_HOUR,
    )
    # Workflow commits state.json after this process exits successfully.
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        log.info("اجرا متوقف شد.")
        raise SystemExit(130)
    except Exception as exc:
        log.exception("اجرای ربات با خطای پیش‌بینی‌نشده متوقف شد (%s).", type(exc).__name__)
        raise SystemExit(1)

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
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, quote_plus, urlencode, urljoin, urlsplit, urlunsplit

import feedparser
import requests

ROOT = Path(__file__).resolve().parent
STATE_PATH = ROOT / "state.json"

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip() or "@nabkhabr"
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()

# Publishing controls. GitHub Actions is scheduled every five minutes. The
# rolling cap remains a ceiling; it is never a target that forces low-quality posts.
POSTS_PER_HOUR = 200
MAX_POSTS_PER_RUN = 20
MAX_POSTS_PER_SOURCE_PER_HOUR = 10
MAX_MEDIA_POST_RATIO = 0.40
MAX_POSTED_URLS_TO_KEEP = 5000
MAX_FEED_AGE_HOURS = 72
MAX_ITEMS_PER_FEED = 30
MAX_FEED_WORKERS = 10
HTTP_TIMEOUT = (4, 8)
RSS_HTTP_TIMEOUT = (3, 5)
TELEGRAM_API = "https://api.telegram.org"
CHANNEL_URL = "https://t.me/Nabkhabr"
POST_DELAY_SECONDS = 1
MAX_IMAGE_URL_LENGTH = 2048

# The process exits before the five-minute Actions job timeout so state.json can
# be committed. This is scheduled execution, not a permanently running server.
RUN_WINDOW_SECONDS = 20_400  # 5 hours 40 minutes; leaves time for setup and state persistence.
COMMAND_POLL_TIMEOUT_SECONDS = 4
RSS_REFRESH_SECONDS = 55

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; NabKhabrNewsBot/4.0; +https://t.me/Nabkhabr)"
}

# Direct Persian RSS sources, plus topic-specific Google News feeds. Google News
# entries are attributed to their original publisher when the RSS item exposes it.
DIRECT_RSS_FEEDS: tuple[tuple[str, str], ...] = (
    ("https://www.digiato.com/feed", "دیجیاتو"),
    ("https://www.isna.ir/rss", "ایسنا"),
    ("https://www.yjc.ir/fa/rss/allnews", "باشگاه خبرنگاران جوان"),
    ("https://www.tabnak.ir/fa/rss/allnews", "تابناک"),
    ("https://www.mehrnews.com/rss", "خبرگزاری مهر"),
    ("https://www.khabaronline.ir/rss", "خبرآنلاین"),
    ("https://www.tasnimnews.com/fa/rss/feed/0/8/0/%D9%85%D9%87%D9%85%D8%AA%D8%B1%DB%8C%D9%86-%D8%A7%D8%AE%D8%A8%D8%A7%D8%B1-%D8%AA%D8%A7%D8%B3%D9%86%DB%8C%D9%85", "تسنیم"),
    ("https://www.asriran.com/fa/rss/allnews", "عصر ایران"),
    ("https://feeds.bbci.co.uk/persian/rss.xml", "بی‌بی‌سی فارسی"),
)

GOOGLE_NEWS_TOPICS: tuple[tuple[str, str], ...] = (
    ("ایران OR سیاست OR جامعه", "اخبار ایران"),
    ("جهان OR بین الملل OR آمریکا OR اروپا OR آسیا", "اخبار جهان"),
    ("اقتصاد OR بازار OR تجارت OR کسب و کار", "اقتصاد و کسب‌وکار"),
    ("فناوری OR تکنولوژی OR گوشی OR اینترنت OR نرم افزار", "فناوری"),
    ("هوش مصنوعی OR رباتیک OR یادگیری ماشین", "هوش مصنوعی"),
    ("علم OR پژوهش OR فضا OR نجوم OR کشف علمی", "علم و پژوهش"),
    ("سلامت OR پزشکی OR بهداشت OR درمان", "سلامت"),
    ("روانشناسی OR روان شناسی OR مغز OR رفتار انسان", "روان‌شناسی"),
    ("ورزش OR فوتبال OR والیبال OR بسکتبال", "ورزش"),
    ("فرهنگ OR سینما OR موسیقی OR کتاب", "فرهنگ و هنر"),
    ("آموزش OR دانشگاه OR دانشجو OR مدرسه", "آموزش"),
    ("محیط زیست OR انرژی OR آب و هوا OR اقلیم", "محیط زیست و انرژی"),
    ("خودرو OR خودروسازی OR خودرو برقی OR حمل و نقل", "خودرو و حمل‌ونقل"),
    ("استارتاپ OR کارآفرینی OR نوآوری OR کسب و کار نوپا", "استارتاپ و نوآوری"),
    ("گردشگری OR سفر OR میراث فرهنگی OR سبک زندگی", "گردشگری و سبک زندگی"),
)

def build_google_news_url(query: str) -> str:
    params = urlencode({"q": query, "hl": "fa", "gl": "IR", "ceid": "IR:fa"}, quote_via=quote_plus)
    return f"https://news.google.com/rss/search?{params}"

RSS_FEEDS: tuple[tuple[str, str], ...] = DIRECT_RSS_FEEDS + tuple(
    (build_google_news_url(query), f"گوگل‌نیوز | {label}")
    for query, label in GOOGLE_NEWS_TOPICS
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
        "posted_title_keys": [],
        "posted_timestamps": [],
        "posted_source_events": [],
        "posted_media_timestamps": [],
    }


def load_state() -> dict[str, Any]:
    # Keep file I/O and JSON parsing in separate blocks. This also makes the
    # exception indentation unambiguous and logs which operation failed.
    try:
        raw_state = STATE_PATH.read_text(encoding="utf-8")
    except OSError as exc:
        log.warning("خواندن state.json ممکن نشد (%s)؛ وضعیت اولیه ساخته می‌شود.", type(exc).__name__)
        return default_state()

    try:
        data = json.loads(raw_state)
    except json.JSONDecodeError as exc:
        log.warning("محتوای state.json معتبر نیست (%s)؛ وضعیت اولیه ساخته می‌شود.", type(exc).__name__)
        return default_state()

    state = default_state()
    if isinstance(data, dict):
        state.update(data)
    if not isinstance(state.get("posted_urls"), list):
        state["posted_urls"] = []
    if not isinstance(state.get("posted_title_keys"), list):
        state["posted_title_keys"] = []
    if not isinstance(state.get("posted_timestamps"), list):
        state["posted_timestamps"] = []
    if not isinstance(state.get("posted_source_events"), list):
        state["posted_source_events"] = []
    if not isinstance(state.get("posted_media_timestamps"), list):
        state["posted_media_timestamps"] = []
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
    """Call Telegram with bounded timeouts; never log token-bearing URLs."""
    if not BOT_TOKEN:
        log.error("BOT_TOKEN در Secrets تنظیم نشده است.")
        return None

    url = f"{TELEGRAM_API}/bot{BOT_TOKEN}/{method}"
    is_read = method in {"getMe", "getChat", "getChatMember", "getWebhookInfo"}
    attempts = 2 if is_read else 1
    request_timeout = HTTP_TIMEOUT
    if method == "getUpdates":
        try:
            poll_wait = max(0, min(10, int((payload or {}).get("timeout", 0))))
        except (TypeError, ValueError):
            poll_wait = 0
        request_timeout = (3, poll_wait + 5)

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
                log.warning("تلگرام محدودیت موقت اعمال کرد؛ retry_after=%s.", retry_after)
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
                log.warning("ارتباط با تلگرام ناموفق بود (%s)؛ یک بار دیگر تلاش می‌شود.", type(exc).__name__)
                time.sleep(1)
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


def normalize_title(value: Any) -> str:
    text = clean_text(value).casefold()
    text = text.replace("ي", "ی").replace("ك", "ک").replace("ۀ", "ه")
    text = re.sub(r"[\u200c\u200f\u200e]", "", text)
    return re.sub(r"[^\w]+", "", text, flags=re.UNICODE)


def publisher_from_entry(entry: Any, fallback: str) -> str:
    source = entry.get("source") or {}
    if isinstance(source, dict):
        name = clean_text(source.get("title") or source.get("name"))
        if name:
            return name[:90]
    return fallback


def fetch_one_feed(feed_index: int, feed_url: str, fallback_source: str) -> tuple[int, str, list[dict[str, Any]]]:
    """Fetch one RSS feed; failures are isolated and never stop other sources."""
    found: list[dict[str, Any]] = []
    try:
        response = requests.get(feed_url, headers=HEADERS, timeout=RSS_HTTP_TIMEOUT)
        response.raise_for_status()
        parsed = feedparser.parse(response.content)
        entries = getattr(parsed, "entries", []) or []
        for entry in entries[:MAX_ITEMS_PER_FEED]:
            title = clean_text(entry.get("title", ""))
            link = canonical_url(entry.get("link", ""))
            if not title or not link:
                continue
            raw_summary = entry.get("summary", "") or entry.get("description", "")
            if not raw_summary and entry.get("content"):
                raw_summary = " ".join(
                    str(part.get("value", ""))
                    for part in entry.get("content", [])
                    if isinstance(part, dict)
                )
            date_struct = entry.get("published_parsed") or entry.get("updated_parsed")
            published_ts = 0
            if date_struct:
                try:
                    published_ts = calendar.timegm(date_struct)
                except (OverflowError, TypeError, ValueError):
                    published_ts = 0
            if published_ts and (time.time() - published_ts) > MAX_FEED_AGE_HOURS * 3600:
                continue
            found.append({
                "title": title[:350],
                "link": link,
                "summary": clean_text(raw_summary)[:2200],
                "source": publisher_from_entry(entry, fallback_source),
                "published_ts": published_ts,
                "media": extract_media(entry, link),
                "feed_index": feed_index,
            })
        log.info("RSS %s: %d خبر خوانده شد.", fallback_source, len(found))
    except requests.HTTPError as exc:
        status = getattr(getattr(exc, "response", None), "status_code", "unknown")
        log.warning("RSS %s پاسخ HTTP ناموفق داد (status=%s).", fallback_source, status)
    except requests.RequestException as exc:
        log.warning("RSS %s در دسترس نبود (%s).", fallback_source, type(exc).__name__)
    except Exception as exc:
        log.warning("RSS %s قابل‌پردازش نبود (%s).", fallback_source, type(exc).__name__)
    return feed_index, fallback_source, found


def recent_source_counts(state: dict[str, Any], now: float | None = None) -> Counter[str]:
    now = time.time() if now is None else now
    valid: list[dict[str, Any]] = []
    counts: Counter[str] = Counter()
    for event in state.get("posted_source_events", []):
        if not isinstance(event, dict):
            continue
        try:
            stamp = float(event.get("timestamp", 0))
        except (TypeError, ValueError):
            continue
        source = clean_text(event.get("source", ""))
        if source and 0 <= now - stamp < 3600:
            valid.append({"timestamp": stamp, "source": source})
            counts[source.casefold()] += 1
    state["posted_source_events"] = valid
    return counts


def fetch_news(state: dict[str, Any]) -> list[dict[str, Any]]:
    """Fetch many outlets concurrently, deduplicate, then round-robin publishers."""
    posted = set(state.get("posted_urls", []))
    posted_title_keys = set(state.get("posted_title_keys", []))
    source_counts = recent_source_counts(state)
    results: list[tuple[int, str, list[dict[str, Any]]]] = []
    with ThreadPoolExecutor(max_workers=MAX_FEED_WORKERS) as pool:
        futures = [
            pool.submit(fetch_one_feed, index, feed_url, source)
            for index, (feed_url, source) in enumerate(RSS_FEEDS)
        ]
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as exc:
                log.warning("دریافت یک منبع خبری ناموفق بود (%s).", type(exc).__name__)

    # Preserve a stable feed order before grouping, independent of thread timing.
    results.sort(key=lambda result: result[0])
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_urls: set[str] = set()
    seen_titles: set[str] = set()
    for _, fallback, feed_items in results:
        for item in feed_items:
            link = item["link"]
            title_key = normalize_title(item["title"])
            if (
                link in posted
                or link in seen_urls
                or not title_key
                or title_key in seen_titles
                or title_key in posted_title_keys
            ):
                continue
            seen_urls.add(link)
            seen_titles.add(title_key)
            source = clean_text(item.get("source") or fallback) or fallback
            item["source"] = source
            grouped[source].append(item)

    for items in grouped.values():
        items.sort(key=lambda item: item.get("published_ts", 0), reverse=True)

    # Start with publishers used least in the previous hour, then take one item
    # per publisher per round. This prevents ISNA or a single aggregator topic
    # from monopolizing the channel when it has a large backlog.
    publishers = sorted(
        grouped,
        key=lambda source: (source_counts[source.casefold()], source.casefold()),
    )
    balanced: list[dict[str, Any]] = []
    while True:
        added = False
        for publisher in publishers:
            if grouped[publisher]:
                balanced.append(grouped[publisher].pop(0))
                added = True
        if not added:
            break

    distribution = Counter(item["source"] for item in balanced)
    log.info("در مجموع %d خبر تازه از %d ناشر پیدا شد: %s", len(balanced), len(distribution), ", ".join(f"{k}={v}" for k, v in distribution.most_common(12)))
    return balanced


def category_for(item: dict[str, Any]) -> str:
    text = f"{item.get('title', '')} {item.get('summary', '')}".casefold()
    # AI is checked first so "هوش مصنوعی" is not misclassified as psychology.
    categories = [
        ("هوش مصنوعی", ("هوش مصنوعی", "artificial intelligence", "chatgpt", "چت‌جی‌پی‌تی", "مدل زبانی", "مدل مولد")),
        ("روان‌شناسی", ("روانشناسی", "روان‌شناسی", "رضایت از زندگی", "معاشرت", "رفتار انسان", "سلامت روان", "ذهن انسان", "باهوش", "تنهایی")),
        ("علم و پژوهش", ("دانشمند", "پژوهش", "تحقیق", "مطالعه", "محقق", "آزمایشگاه", "کشف علمی", "فضا", "ناسا", "علمی")),
        ("فناوری", ("فناوری", "تکنولوژی", "گوشی", "موبایل", "نرم‌افزار", "سخت‌افزار", "اینترنت", "اپلیکیشن", "چیپ", "پردازنده")),
        ("اقتصاد", ("اقتصاد", "تورم", "بازار", "بورس", "قیمت", "دلار", "بانک", "سرمایه‌گذاری", "کسب‌وکار", "تجارت")),
        ("سلامت", ("سلامت", "پزشکی", "بیماری", "درمان", "دارو", "بهداشت")),
        ("ورزش", ("ورزش", "فوتبال", "والیبال", "بسکتبال", "المپیک")),
        ("فرهنگ و هنر", ("سینما", "فیلم", "موسیقی", "کتاب", "هنر", "فرهنگ")),
        ("محیط زیست", ("محیط زیست", "اقلیم", "آب و هوا", "انرژی", "آلودگی")),
        ("آموزش", ("دانشگاه", "دانشجو", "مدرسه", "آموزش", "کنکور")),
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


def extract_media(entry: Any, base_url: str = "") -> dict[str, str] | None:
    """Use media explicitly exposed by RSS; do not crawl arbitrary web pages."""
    candidates: list[tuple[str, str]] = []

    def add(url: Any, mime: Any = "") -> None:
        raw_url = urljoin(base_url, str(url).strip()) if base_url and url else url
        clean_url = safe_media_url(raw_url)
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
    category = html.escape(category_for(item))
    intro = html.escape(editorial_intro(item))

    body = f"<blockquote>{html.escape(excerpt)}</blockquote>\n\n" if excerpt else ""
    return (
        f"🔴 <b>{intro}</b>  |  <b>{category}</b>\n\n"
        f"📰 <b>{title}</b>\n\n"
        f"{body}"
        f"🗞 منبع: <b>{source}</b>\n"
        f'🔗 <a href="{link}">جزئیات و متن کامل خبر</a>\n\n'
        "━━━━━━━━━━━━━━━━━━\n"
        f'📣 <a href="{CHANNEL_URL}">ناب‌خبر | خبرهای مهم، روشن و به‌روز</a>'
    )


def send_post(item: dict[str, Any], *, allow_media: bool = True) -> str | None:
    """Return media type or ``text``; never scrape each article for an image."""
    media = (item.get("media") or {}) if allow_media else {}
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
            log.info("رسانهٔ موجود در RSS همراه خبر ارسال شد: %s", media_type)
            return str(media_type)
        log.warning("ارسال رسانه موفق نبود؛ نسخهٔ متنی خبر ارسال می‌شود.")

    # Do not scrape each article's Open Graph image: that made nearly every
    # article appear as a photo. A post is text-only unless RSS explicitly has media.
    text_result = telegram_call(
        "sendMessage",
        {
            "chat_id": CHANNEL_ID,
            "text": format_post(item),
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
    )
    return "text" if text_result is not None else None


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


def recent_media_count(state: dict[str, Any], now: float | None = None) -> int:
    now = time.time() if now is None else now
    valid: list[float] = []
    for value in state.get("posted_media_timestamps", []):
        try:
            stamp = float(value)
        except (TypeError, ValueError):
            continue
        if 0 <= now - stamp < 3600:
            valid.append(stamp)
    state["posted_media_timestamps"] = valid
    return len(valid)


def post_items(state: dict[str, Any], items: list[dict[str, Any]], count: int) -> int:
    if not CHANNEL_ID:
        log.error("CHANNEL_ID تنظیم نشده است.")
        return 0

    sent = 0
    source_counts = recent_source_counts(state)
    for item in items:
        if sent >= count:
            break
        if recent_post_count(state) >= POSTS_PER_HOUR:
            log.warning("سقف ۲۰۰ پست در ۶۰ دقیقهٔ اخیر پر شده؛ انتشار متوقف شد.")
            break

        source = clean_text(item.get("source", "منبع نامشخص")) or "منبع نامشخص"
        if source_counts[source.casefold()] >= MAX_POSTS_PER_SOURCE_PER_HOUR:
            log.info("سهمیهٔ ساعتی ناشر %s پر شده؛ خبر بعدی بررسی می‌شود.", source)
            continue

        recent_total = recent_post_count(state)
        media_count = recent_media_count(state)
        # Evaluate the share after a possible media post, not before it.
        # During the first few posts, allow one media item to avoid a text-only start.
        if recent_total < 3:
            allow_media = media_count == 0
        else:
            allow_media = ((media_count + 1) / (recent_total + 1)) <= MAX_MEDIA_POST_RATIO
        delivery = send_post(item, allow_media=allow_media)
        if not delivery:
            log.error("ارسال ناموفق بود؛ این خبر به‌عنوان ارسال‌شده ثبت نمی‌شود.")
            break

        stamp = time.time()
        if delivery in {"photo", "video", "animation"}:
            state.setdefault("posted_media_timestamps", []).append(stamp)
        state.setdefault("posted_urls", []).append(item["link"])
        state["posted_urls"] = state["posted_urls"][-MAX_POSTED_URLS_TO_KEEP:]
        title_key = normalize_title(item.get("title", ""))
        if title_key:
            state.setdefault("posted_title_keys", []).append(title_key)
            state["posted_title_keys"] = state["posted_title_keys"][-MAX_POSTED_URLS_TO_KEEP:]
        state.setdefault("posted_timestamps", []).append(stamp)
        state.setdefault("posted_source_events", []).append({"timestamp": stamp, "source": source})
        source_counts[source.casefold()] += 1
        sent += 1
        save_state(state)
        log.info("خبر منتشر شد از %s: %s", source, clean_text(item.get("title", ""))[:100])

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
        "⏱ بررسی فرمان‌ها در زمان فعال‌بودن اجرای GitHub تقریباً هر ۴ ثانیه\n"
        "🖼 عکس/ویدیو: فقط اگر خود RSS رسانه داشته باشد؛ در غیر این صورت متن خالص\n"
        "📰 منابع: چند خبرگزاری فارسی + خوراک‌های موضوعی متنوع از گوگل‌نیوز\n"
        "🖼 سهم رسانه‌دارها: حداکثر ۴۰٪ پست‌ها؛ بقیه متن خالص\n"
        "📊 سقف انتشار: حداکثر ۲۰۰ خبر در هر ۶۰ دقیقه (۲۰ خبر در هر اجرا)\n"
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
            f"تعداد ناشران در فهرست RSS: {len(RSS_FEEDS)}\n"
            "بررسی فرمان‌ها: هنگام اجرای GitHub تقریباً هر ۴ ثانیه\n"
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
        send_text(chat_id, f"🔎 درخواست حداکثر {count} خبر ثبت شد؛ سقف ۲۰۰ پست در ۶۰ دقیقه رعایت می‌شود.")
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

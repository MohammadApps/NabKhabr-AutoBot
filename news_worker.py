#!/usr/bin/env python3
"""NabKhabr: scheduled Telegram news publisher for GitHub Actions.

Each scheduled run checks RSS feeds and Telegram commands, then publishes at
most one automatic item. Durable state is stored in state.json and committed
by the workflow after the script exits.
"""
from __future__ import annotations

import calendar
import html
import json
import logging
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import feedparser
import requests

ROOT = Path(__file__).resolve().parent
STATE_PATH = ROOT / "state.json"

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "").strip() or "@nabkhabr"
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()

POSTS_PER_HOUR = 10
MAX_POSTED_URLS_TO_KEEP = 3000
MAX_FEED_AGE_HOURS = 72
MAX_ITEMS_PER_FEED = 35
HTTP_TIMEOUT = (10, 22)
TELEGRAM_API = "https://api.telegram.org"
CHANNEL_URL = "https://t.me/Nabkhabr"
POST_DELAY_SECONDS = 1

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; NabKhabrNewsBot/3.0; +https://t.me/Nabkhabr)"
}

# These Persian feeds were reachable in the previous diagnostic run.
# Zoomit was removed because its old RSS endpoint returned HTTP 404.
RSS_FEEDS: tuple[tuple[str, str], ...] = (
    ("https://www.digiato.com/feed", "دیجیاتو"),
    ("https://www.isna.ir/rss", "ایسنا"),
    (
        "https://news.google.com/rss/search?q=%D9%81%D9%86%D8%A7%D9%88%D8%B1%DB%8C+OR+%D9%87%D9%88%D8%B4+%D9%85%D8%B5%D9%86%D9%88%D8%B9%DB%8C+OR+%D8%A7%DB%8C%D9%86%D8%AA%D8%B1%D9%86%D8%AA+OR+%D8%A7%D9%82%D8%AA%D8%B5%D8%A7%D8%AF+OR+%D8%A7%DB%8C%D8%B1%D8%A7%D9%86&hl=fa&gl=IR&ceid=IR:fa",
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
    for attempt in range(3):
        try:
            response = requests.post(url, json=payload or {}, timeout=HTTP_TIMEOUT)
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
                if attempt < 2:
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
            if attempt < 2:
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
            response = requests.get(feed_url, headers=HEADERS, timeout=HTTP_TIMEOUT)
            response.raise_for_status()
            parsed = feedparser.parse(response.content)
            if not parsed.entries:
                log.warning("RSS %s: خبر قابل‌خواندن پیدا نشد.", source)
                continue

            accepted = 0
            for entry in parsed.entries[:MAX_ITEMS_PER_FEED]:
                title = clean_text(entry.get("title", ""))
                link = canonical_url(entry.get("link", ""))
                summary = clean_text(entry.get("summary", "") or entry.get("description", ""))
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
    categories = [
        ("هوش مصنوعی", ("هوش مصنوعی", " artificial intelligence", " ai ", "chatgpt", "چت‌جی‌پی‌تی", "مدل زبانی")),
        ("فناوری", ("فناوری", "تکنولوژی", "گوشی", "موبایل", "نرم‌افزار", "سخت‌افزار", "اینترنت", "اپلیکیشن", "چیپ", "پردازنده")),
        ("اقتصاد", ("اقتصاد", "تورم", "بازار", "بورس", "قیمت", "دلار", "بانک", "سرمایه‌گذاری")),
        ("علم و دانش", ("دانشمند", "پژوهش", "تحقیق", "فضا", "ناسا", "علمی", "کشف", "آزمایشگاه")),
        ("جهان", ("جهان", "آمریکا", "اروپا", "چین", "روسیه", "انتخابات", "بین‌الملل")),
    ]
    for category, keywords in categories:
        if any(keyword in text for keyword in keywords):
            return category
    return "خبر روز"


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


def format_post(item: dict[str, Any], summary: str | None = None) -> str:
    """Build a clean Persian post; no AI is needed and nothing is invented."""
    title = html.escape(clean_text(item.get("title", "خبر تازه")))
    source = html.escape(clean_text(item.get("source", "منبع خبری")))
    link = html.escape(canonical_url(item.get("link", "")), quote=True)
    excerpt = trim_summary(summary if summary is not None else item.get("summary", ""))
    if excerpt:
        content = f"📝 {html.escape(excerpt)}\n\n"
    else:
        content = ""

    date_text = published_label(item.get("published_ts", 0))
    date_line = f"🕒 زمان انتشار: {html.escape(date_text)}\n" if date_text else ""
    category = html.escape(category_for(item))

    return (
        f"🟦 <b>ناب‌خبر</b>  │  <b>{category}</b>\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        f"📰 <b>{title}</b>\n\n"
        f"{content}"
        f"🗞 منبع: <b>{source}</b>\n"
        f"{date_line}"
        f'🔗 <a href="{link}">خواندن گزارش کامل</a>\n\n'
        "━━━━━━━━━━━━━━━━━━\n"
        f'📣 <a href="{CHANNEL_URL}">برای خبرهای بیشتر، ناب‌خبر را دنبال کنید</a>'
    )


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
            log.warning("سقف ۱۰ پست در ۶۰ دقیقهٔ اخیر پر شده؛ انتشار متوقف شد.")
            break

        message = format_post(item)
        result = telegram_call(
            "sendMessage",
            {
                "chat_id": CHANNEL_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": False,
            },
        )
        if result is None:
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
        "⏱ زمان‌بندی خودکار: تقریباً هر ۶ دقیقه یک بررسی\n"
        "🔟 سقف انتشار: حداکثر ۱۰ خبر در هر ۶۰ دقیقه"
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
            "بررسی خودکار: تقریباً هر ۶ دقیقه",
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
            count = max(1, min(10, int(args[0])))
        send_text(chat_id, f"🔎 حداکثر {count} خبر تازه بررسی و منتشر می‌شود؛ سقف ساعتی همچنان رعایت خواهد شد.")
        return count
    return 0


def poll_telegram_updates(state: dict[str, Any]) -> int:
    """Read queued commands. State is saved only when updates were consumed."""
    # This project uses getUpdates polling, not a webhook.
    telegram_call("deleteWebhook", {"drop_pending_updates": False})

    try:
        offset = int(state.get("update_offset", 0))
    except (TypeError, ValueError):
        offset = 0

    updates = telegram_call(
        "getUpdates",
        {"offset": offset, "timeout": 0, "allowed_updates": ["message"]},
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

    manual_count = poll_telegram_updates(state)

    if manual_count:
        items = fetch_news(state)
        sent = post_items(state, items, manual_count)
        log.info("درخواست دستی: %d از %d خبر منتشر شد.", sent, manual_count)
    elif state.get("auto_mode", True):
        if recent_post_count(state) >= POSTS_PER_HOUR:
            log.info("سقف ۱۰ پست در ساعت اخیر تکمیل است؛ این نوبت رد شد.")
        else:
            items = fetch_news(state)
            if items:
                sent = post_items(state, items, 1)
                log.info("انتشار خودکار: %d خبر.", sent)
            else:
                log.info("خبر تازه‌ای پیدا نشد؛ پستی ارسال نشد.")
    else:
        log.info("انتشار خودکار خاموش است.")

    # Changes are saved by poll_telegram_updates() or post_items().
    # No write is made on empty runs, avoiding unnecessary repository commits.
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

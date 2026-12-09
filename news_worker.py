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

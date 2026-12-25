#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Ежедневный сборщик российских IPTV-каналов для GitHub Actions.
Поиск (Google -> Yandex -> DuckDuckGo -> Bing -> ddgs -> Mojeek) с VLESS-прокси
+ GitHub API + доверенные источники + ручные sources.txt
-> фильтр "Россия, без спорта и радио" -> проверка потоков -> checked.m3u.
"""

import argparse
import asyncio
import json
import os
import random
import re
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import (parse_qs, parse_qsl, quote, unquote, urlencode,
                          urljoin, urlsplit, urlunsplit)

import aiohttp
import requests
import yaml
from bs4 import BeautifulSoup

# --- настройки (меняются через переменные окружения) ---
DAYS_FRESH = int(os.getenv("DAYS_FRESH", "31"))
RESULTS_PER_QUERY = 7
MAX_CHECK = int(os.getenv("MAX_CHECK", "4000"))
CONCURRENCY = int(os.getenv("CONCURRENCY", "25"))
TIMEOUT = int(os.getenv("TIMEOUT", "12"))
FFMPEG = shutil.which(os.getenv("FFMPEG_PATH", "ffmpeg"))
TESSERACT = shutil.which(os.getenv("TESSERACT_PATH", "tesseract"))
FFMPEG_SECONDS = 3
FFMPEG_TIMEOUT = 12
FFMPEG_CONCURRENCY = 4
OCR_SAMPLE_SECONDS = 3
OCR_TIMEOUT = 10
SUBSCRIPTION_NOTICE_RE = re.compile(
    r"(?:"
    r"подписк.{0,160}(?:продл(?:ить|ите|и|ения|ение|евать)|продл(?!ен)\b|"
    r"проди\w{0,8}|оплат(?:ить|ите|у)|не\s*оплач\w*|"
    r"оплат.{0,40}(?:не прош|не удалось|ошибк|не выполн)|"
    r"(?:не удалось|ошибк|не прош).{0,40}оплат|истек\w*|законч\w*|забыли)|"
    r"(?:продл(?:ить|ите|и|ения|ение|евать)|продл(?!ен)\b|проди\w{0,8}|"
    r"оплат(?:ить|ите|у)|не\s*оплач\w*|"
    r"оплат.{0,40}(?:не прош|не удалось|ошибк|не выполн)|"
    r"(?:не удалось|ошибк|не прош).{0,40}оплат|истек\w*|законч\w*|забыли)"
    r".{0,160}подписк|"
    r"оплат.{0,80}подписк.{0,80}(?:не прош|не удалось|ошибк|не выполн)|"
    r"(?:не прош|не удалось|ошибк|не выполн).{0,80}оплат.{0,80}подписк|"
    r"забыли.{0,80}(?:продл|проди|подписк)|"
    r"subscription.{0,160}(?:renew|expired|payment)|"
    r"(?:renew|expired|payment).{0,160}subscription"
    r")",
    re.I | re.S)
ACCESS_NOTICE_RE = re.compile(
    r"(?:"
    r"(?:недоступ|не\s+доступ).{0,120}(?:канал|террит|подписк|провер)|"
    r"(?:канал|террит|подписк|провер).{0,120}(?:недоступ|не\s+доступ)|"
    r"террит.{0,120}(?:недоступ|не\s+доступ|подписк|истек|огранич|заблок)|"
    r"(?:недоступ|не\s+доступ|подписк|истек|огранич|заблок).{0,120}террит|"
    r"провер.{0,100}(?:недоступ|не\s+доступ|террит|истек|оплат)|"
    r"(?:недоступ|не\s+доступ|террит|истек|оплат).{0,100}провер|"
    r"провер.{0,100}канал.{0,100}(?:недоступ|не\s+доступ|террит|"
    r"подписк|истек|оплат|огранич|закрыт|заблок)|"
    r"(?:недоступ|не\s+доступ|террит|подписк|истек|оплат|огранич|"
    r"закрыт|заблок).{0,100}канал.{0,100}провер|"
    r"провер.{0,80}доступ.{0,80}канал|"
    r"канал.{0,80}доступ.{0,80}провер"
    r")",
    re.I | re.S)
PACKAGE_ACCESS_NOTICE_RE = re.compile(
    r"(?:оплат\w*|подключ\w*|активир\w*|приобрест\w*|пополн\w*).{0,100}"
    r"(?:пакет\w*|подписк\w*|канал\w*|просмотр\w*|услуг\w*|доступ\w*)|"
    r"(?:пакет\w*|подписк\w*|канал\w*|просмотр\w*|услуг\w*|доступ\w*).{0,100}"
    r"(?:оплат\w*|подключ\w*|активир\w*|приобрест\w*|пополн\w*)|"
    r"(?:закодир\w*|кодир\w*).{0,100}(?:канал\w*|пакет\w*|подписк\w*)|"
    r"(?:канал\w*|пакет\w*|подписк\w*).{0,100}(?:закодир\w*|кодир\w*)",
    re.I | re.S)
TRICOLOR_ACCESS_NOTICE_RE = re.compile(
    r"(?:триколор|tricolor).{0,120}"
    r"(?:оплат\w*|подключ\w*|подписк\w*|пакет\w*|закодир\w*|кодир\w*|доступ\w*)|"
    r"(?:оплат\w*|подключ\w*|подписк\w*|пакет\w*|закодир\w*|кодир\w*|доступ\w*).{0,120}"
    r"(?:триколор|tricolor)",
    re.I | re.S)
STRICT_RU = os.getenv("STRICT_RU", "0") == "1"
EXCLUDE_SHOP = os.getenv("EXCLUDE_SHOP", "1") == "1"
PROXY = os.getenv("PROXY_URL") or None
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
EPG_URL = os.getenv("EPG_URL",
                    "https://epgshare01.online/epgshare01/epg_ripper_viva-russia.ru.xml.gz")

OUT_FILE = Path("checked.m3u")
DATA_DIR = Path("data")
MANUAL_FILE = Path("sources.txt")
CONFIG_FILE = Path("config.yaml")
DATA_DIR.mkdir(exist_ok=True)
NOW = datetime.now(timezone.utc)
CUTOFF = NOW - timedelta(days=DAYS_FRESH)

BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")
VLC_UA = "VLC/3.0.20 LibVLC/3.0.20"

QUERIES = [
    "бесплатный iptv list github Россия",
    "iptv m3u плейлист Россия самообновляемый",
    "iptv плейлист российские каналы рабочий m3u",
    "бесплатные iptv каналы Россия m3u скачать",
    "iptv playlist russia m3u github",
    "russian iptv m3u free auto updated",
    "iptv m3u россия новости кино",
    "самообновляемый iptv плейлист m3u россия",
    "iptv россия плейлист github raw",
    "free iptv russia m3u8 playlist",
    "iptv лист Россия рабочие каналы",
    "iptv m3u russia news movies playlist",
]

SEED_PLAYLISTS = [
    "https://iptv-org.github.io/iptv/countries/ru.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/ru.m3u",
    "https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8",
]

SKIP_HOSTS = ("google.", "gstatic.", "youtube.", "youtu.be", "bing.com",
              "microsoft.", "yandex.", "duckduckgo.", "mojeek.", "w3.org",
              "schema.org", "policies.", "facebook.", "instagram.", "pinterest.")


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


@dataclass
class Entry:
    name: str
    url: str
    group: str = ""
    tvg_id: str = ""
    tvg_country: str = ""
    logo: str = ""
    referrer: str = ""
    ua: str = ""
    source: str = "web"
    score: int = 1


# ---------- VLESS прокси для обхода капч поисковиков ----------
PROXY_LIST = []
PROXY_LAST_LOAD = 0
PROXY_CACHE_TTL = 3600


def load_proxy_list():
    global PROXY_LIST, PROXY_LAST_LOAD
    
    if not CONFIG_FILE.exists():
        return []
    
    now = time.time()
    if PROXY_LIST and (now - PROXY_LAST_LOAD) < PROXY_CACHE_TTL:
        return PROXY_LIST
    
    try:
        cfg = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))
        search_cfg = cfg.get("search", {})
        if not search_cfg.get("vless_enabled"):
            return []
        
        source = search_cfg.get("vless_source", "")
        if not source:
            return []
        
        r = requests.get(source, timeout=10)
        if r.status_code == 200:
            lines = [l.strip() for l in r.text.splitlines() if l.strip() and not l.startswith("#")]
            PROXY_LIST = lines
            PROXY_LAST_LOAD = now
            log(f"Загружено {len(PROXY_LIST)} прокси")
        else:
            log(f"Не удалось загрузить прокси: HTTP {r.status_code}")
    except Exception as e:
        log(f"Ошибка загрузки прокси: {e}")
    
    return PROXY_LIST


def get_random_proxy():
    proxies = load_proxy_list()
    if not proxies:
        return None
    return random.choice(proxies)


def parse_vless_proxy(proxy_str):
    if not proxy_str:
        return None
    
    if proxy_str.startswith(("socks5://", "http://", "https://")):
        return proxy_str
    
    if proxy_str.startswith("vless://"):
        try:
            rest = proxy_str[8:]
            uuid_part, host_part = rest.split("@", 1)
            host_port = host_part.split("?")[0]
            return f"socks5://{host_port}"
        except Exception:
            return None
    
    return None


# ---------- ручные источники ----------
def load_manual():
    urls = []
    if MANUAL_FILE.exists():
        for line in MANUAL_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            u = line.split()[0]
            if u.startswith("http") and u not in urls:
                urls.append(u)
    log(f"sources.txt: ручных источников {len(urls)}")
    return urls


# ---------- поиск ----------
class EngineBlocked(Exception):
    pass


def _get(url, params=None, timeout=20, use_proxy=True):
    proxies = None
    
    if use_proxy and load_proxy_list():
        proxy_str = get_random_proxy()
        proxy_url = parse_vless_proxy(proxy_str)
        if proxy_url:
            proxies = {"http": proxy_url, "https": proxy_url}
            log(f"Используется прокси: {proxy_url[:50]}...")
    
    headers = {"User-Agent": BROWSER_UA, "Accept-Language": "ru,en;q=0.8"}
    
    for attempt in range(3):
        try:
            r = requests.get(url, params=params, timeout=timeout, 
                           proxies=proxies, headers=headers)
            return r
        except Exception as e:
            if attempt == 2:
                raise
            if use_proxy and load_proxy_list():
                proxy_str = get_random_proxy()
                proxy_url = parse_vless_proxy(proxy_str)
                if proxy_url:
                    proxies = {"http": proxy_url, "https": proxy_url}
            time.sleep(1)


def _clean_links(links):
    out = []
    for u in links:
        if not u or not u.startswith("http"):
            continue
        host = urlsplit(u).netloc.lower()
        if any(d in host for d in SKIP_HOSTS):
            continue
        if u not in out:
            out.append(u)
    return out


def eng_google(q):
    found = []
    vless_tries = 5
    if CONFIG_FILE.exists():
        cfg = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))
        vless_tries = cfg.get("search", {}).get("vless_tries", 5)
    
    for start in (0, 10):
        success = False
        for attempt in range(vless_tries):
            try:
                r = _get("https://www.google.com/search",
                         params={"q": q, "hl": "ru", "gbv": "1", "start": start,
                                 "tbs": "qdr:m", "filter": "0"},
                         use_proxy=True)
                
                low = r.text.lower()
                if "/sorry/" in r.url or "consent.google" in r.url:
                    log(f"Google: капча (попытка {attempt + 1}/{vless_tries})")
                    time.sleep(2)
                    continue
                
                if "enablejs" in low or "unusual traffic" in low:
                    log(f"Google: блокировка (попытка {attempt + 1}/{vless_tries})")
                    time.sleep(2)
                    continue
                
                soup = BeautifulSoup(r.text, "lxml")
                for a in soup.select("a[href]"):
                    href = a["href"]
                    if href.startswith("/url?"):
                        qs = parse_qs(urlsplit(href).query)
                        href = (qs.get("q") or qs.get("url") or [""])[0]
                    found.append(href)
                
                found = _clean_links(found)
                if len(found) >= RESULTS_PER_QUERY:
                    success = True
                    break
            except Exception as e:
                log(f"Google: ошибка {type(e).__name__} (попытка {attempt + 1}/{vless_tries})")
                time.sleep(1)
        
        if success:
            break
        time.sleep(1)
    
    return found[:RESULTS_PER_QUERY]


def eng_yandex(q):
    found = []
    vless_tries = 5
    if CONFIG_FILE.exists():
        cfg = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))
        vless_tries = cfg.get("search", {}).get("vless_tries", 5)
    
    for attempt in range(vless_tries):
        try:
            r = _get("https://yandex.ru/search/",
                     params={"text": q, "lr": "213", "within": "77"},
                     use_proxy=True)
            
            low = r.text.lower()
            if "captcha" in r.url.lower() or "smartcaptcha" in low or "showcaptcha" in r.url.lower():
                log(f"Yandex: капча (попытка {attempt + 1}/{vless_tries})")
                time.sleep(2)
                continue
            
            soup = BeautifulSoup(r.text, "lxml")
            links = [a.get("href", "") for a in soup.select("li.serp-item a[href^='http']")]
            found = _clean_links(links)[:RESULTS_PER_QUERY]
            
            if found:
                break
        except Exception as e:
            log(f"Yandex: ошибка {type(e).__name__} (попытка {attempt + 1}/{vless_tries})")
            time.sleep(1)
    
    return found


def eng_ddg_html(q):
    r = _get("https://html.duckduckgo.com/html/", params={"q": q, "df": "m", "kl": "ru-ru"})
    if r.status_code != 200 or "anomaly" in r.text.lower():
        raise EngineBlocked("duckduckgo html: блокировка")
    soup = BeautifulSoup(r.text, "lxml")
    links = []
    for a in soup.select("a.result__a"):
        href = a.get("href", "")
        if "uddg=" in href:
            href = unquote(parse_qs(urlsplit(href).query).get("uddg", [""])[0])
        links.append(href)
    return _clean_links(links)[:RESULTS_PER_QUERY]


def eng_bing(q):
    found = []
    vless_tries = 5
    if CONFIG_FILE.exists():
        cfg = yaml.safe_load(CONFIG_FILE.read_text(encoding="utf-8"))
        vless_tries = cfg.get("search", {}).get("vless_tries", 5)
    
    for attempt in range(vless_tries):
        try:
            r = _get("https://www.bing.com/search",
                     params={"q": q, "count": "20", "setlang": "ru",
                             "qft": " filterui:age-lt43200"},
                     use_proxy=True)
            
            low = r.text.lower()
            if "captcha" in r.url.lower() or "challenge" in r.url.lower():
                log(f"Bing: капча (попытка {attempt + 1}/{vless_tries})")
                time.sleep(2)
                continue
            
            soup = BeautifulSoup(r.text, "lxml")
            links = [a.get("href", "") for a in soup.select("li.b_algo h2 a[href]")]
            found = _clean_links(links)[:RESULTS_PER_QUERY]
            
            if found:
                break
        except Exception as e:
            log(f"Bing: ошибка {type(e).__name__} (попытка {attempt + 1}/{vless_tries})")
            time.sleep(1)
    
    return found


def eng_ddgs(q):
    from ddgs import DDGS
    d = DDGS(proxy=PROXY, timeout=10, verify=False)
    res = d.text(q, region="ru-ru", safesearch="off", timelimit="m",
                 max_results=RESULTS_PER_QUERY, backend="auto")
    return _clean_links([x.get("href", "") for x in res])[:RESULTS_PER_QUERY]


def eng_mojeek(q):
    r = _get("https://www.mojeek.com/search", params={"q": q})
    soup = BeautifulSoup(r.text, "lxml")
    links = []
    for li in soup.select("ul.results-standard li"):
        a = li.find("a", href=True)
        if a:
            links.append(a["href"])
    return _clean_links(links)[:RESULTS_PER_QUERY]


ENGINES = [("google", eng_google), ("yandex", eng_yandex),
           ("duckduckgo", eng_ddg_html), ("bing", eng_bing),
           ("ddgs", eng_ddgs), ("mojeek", eng_mojeek)]


def search_all():
    urls, dead, empty = set(), set(), {}
    for q in QUERIES:
        got = []
        for name, fn in ENGINES:
            if name in dead:
                continue
            try:
                got = fn(q)
            except Exception as e:
                dead.add(name)
                log(f"поиск: {name} недоступен ({str(e)[:80]})")
                continue
            if got:
                log(f"поиск: '{q}' -> {name}: {len(got)} ссылок")
                break
            empty[name] = empty.get(name, 0) + 1
            if empty[name] >= 3:
                dead.add(name)
        urls.update(got)
        time.sleep(1.5)
    log(f"поиск: всего уникальных ссылок {len(urls)}")
    return list(urls)


# ---------- разбор найденных ссылок и второй уровень ----------
M3U_LINK_RE = re.compile(r'https?://[^\s"\'<>]+?\.m3u8?(?:\?[^\s"\'<>]*)?', re.I)
GH_REPO_RE = re.compile(r"https?://github\.com/([A-Za-z0-9_.\-]+/[A-Za-z0-9_.\-]+)")


def split_urls(urls):
    direct, repos, pages = [], set(), []
    for u in urls:
        host = urlsplit(u).netloc.lower()
        if "raw.githubusercontent.com" in host:
            direct.append(u)
        elif "github.com" in host:
            m = re.match(r"https?://github\.com/([\w.\-]+/[\w.\-]+)(?:/(blob|tree)/([^/]+)/(.+))?", u)
            if not m:
                continue
            full = m[1].removesuffix(".git")
            path = (m[4] or "").split("?")[0]
            if m[2] == "blob" and re.search(r"\.m3u8?$", path, re.I):
                direct.append(f"https://raw.githubusercontent.com/{full}/{m[3]}/{path}")
            else:
                repos.add(full)
        elif re.search(r"\.m3u8?(?:$|\?)", u, re.I):
            direct.append(u)
        else:
            pages.append(u)
    return direct, repos, pages


def mine_pages(pages, limit=35):
    direct, repos, inline = [], set(), []
    for u in pages[:limit]:
        try:
            if re.match(r"https?://t\.me/(?!s/)\w+", u):
                u = u.replace("t.me/", "t.me/s/", 1)
            r = _get(u, timeout=20)
            ctype = r.headers.get("content-type", "")
            if "html" not in ctype and "text" not in ctype:
                continue
            text = r.text[:2_000_000].replace("&amp;", "&")
            if "#EXTM3U" in text:
                plain = BeautifulSoup(text, "lxml").get_text("\n") if "<" in text[:200] else text
                inline.append((u, plain))
            direct += M3U_LINK_RE.findall(text)
            repos.update(GH_REPO_RE.findall(text))
        except Exception:
            continue
        time.sleep(0.3)
    return direct, repos, inline


# ---------- GitHub API ----------
def gh_get(path, params=None):
    h = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    if GITHUB_TOKEN:
        h["Authorization"] = "Bearer " + GITHUB_TOKEN
    return requests.get("https://api.github.com" + path, params=params, headers=h, timeout=30)


def github_repos(extra, forced=frozenset()):
    repos = {}
    qs = ["iptv russia", "iptv russian", "iptv россия", "m3u russia",
          "iptv playlist ru", "iptv русские каналы"]
    for q in qs:
        try:
            r = gh_get("/search/repositories",
                       {"q": f"{q} pushed:>={CUTOFF:%Y-%m-%d}",
                        "sort": "updated", "order": "desc", "per_page": 30})
            if r.status_code != 200:
                log(f"github: поиск '{q}' -> HTTP {r.status_code}")
                continue
            for it in r.json().get("items", []):
                repos[it["full_name"]] = it.get("default_branch") or "master"
        except Exception as e:
            log(f"github: поиск не удался ({str(e)[:60]})")
        time.sleep(2)
    for full in extra:
        full = full.removesuffix(".git")
        if full.lower().startswith(("topics/", "orgs/", "sponsors/", "collections/")):
            continue
        if full in repos:
            continue
        try:
            r = gh_get("/repos/" + full)
            if r.status_code != 200:
                continue
            j = r.json()
            pushed = datetime.fromisoformat(j["pushed_at"].replace("Z", "+00:00"))
            if pushed >= CUTOFF or full in forced:
                repos[full] = j.get("default_branch") or "master"
        except Exception:
            continue
    log(f"github: свежих репозиториев {len(repos)}")
    return repos


def github_playlists(repos, label="github"):
    urls = []
    ru_file = re.compile(r"(?:^|[^a-z])(?:ru|rus|russian|russia)(?:[^a-z]|$)|россия|русск", re.I)
    for i, (full, branch) in enumerate(sorted(repos.items())):
        if i >= 70:
            break
        try:
            r = gh_get(f"/repos/{full}/git/trees/{branch}", {"recursive": "1"})
            if r.status_code != 200:
                continue
            tree = r.json().get("tree", [])
            files = [t for t in tree if t.get("type") == "blob"
                     and t["path"].lower().endswith((".m3u", ".m3u8"))
                     and 0 < t.get("size", 0) < 8_000_000]
            ru = [t for t in files if ru_file.search(t["path"])]
            pick = ru or (files if ru_file.search(full) else [])
            for t in pick[:6]:
                urls.append(f"https://raw.githubusercontent.com/{full}/{branch}/{quote(t['path'])}")
        except Exception:
            continue
        time.sleep(0.4)
    log(f"{label}: найдено плейлистов {len(urls)}")
    return urls


# ---------- доверенный источник iptv-org ----------
CH, LOGOS = {}, {}


def base_id(tvg_id):
    return (tvg_id or "").split("@")[0]


def load_iptv_org():
    entries = []
    try:
        for c in requests.get("https://iptv-org.github.io/api/channels.json", timeout=60).json():
            CH[c["id"]] = c
        for l in requests.get("https://iptv-org.github.io/api/logos.json", timeout=60).json():
            if l.get("channel") and l["channel"] not in LOGOS:
                LOGOS[l["channel"]] = l["url"]
        streams = requests.get("https://iptv-org.github.io/api/streams.json", timeout=60).json()
        for s in streams:
            ch = CH.get(s.get("channel") or "")
            if not ch or ch.get("country") != "RU" or ch.get("is_nsfw"):
                continue
            if not (s.get("url") or "").startswith("http"):
                continue
            geo = "Geo-blocked" in (s.get("labels") or [])
            entries.append(Entry(
                name=s.get("title") or ch["name"], url=s["url"],
                group=",".join(ch.get("categories") or []),
                tvg_id=ch["id"], tvg_country="RU", logo=LOGOS.get(ch["id"], ""),
                referrer=s.get("referrer") or "", ua=s.get("user_agent") or "",
                source="iptv-org", score=4 - (2 if geo else 0)))
        log(f"iptv-org: российских потоков {len(entries)}, каналов в базе {len(CH)}")
    except Exception as e:
        log(f"iptv-org: данные недоступны ({str(e)[:80]}), работаем по эвристикам")
    return entries


# ---------- парсинг m3u ----------
ATTR_RE = re.compile(r'([A-Za-z0-9\-]+)="([^"]*)"')


def parse_m3u(text, base_url, source, score):
    entries = []
    name, attrs, group, ref, ua = None, {}, "", "", ""
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#EXTINF"):
            attrs = dict(ATTR_RE.findall(line))
            name = line.split(",", 1)[1].strip() if "," in line else ""
            group = attrs.get("group-title", "")
        elif line.startswith("#EXTGRP:"):
            group = line.split(":", 1)[1].strip() or group
        elif line.startswith("#EXTVLCOPT:"):
            opt = line.split(":", 1)[1]
            low = opt.lower()
            if low.startswith("http-referrer="):
                ref = opt.split("=", 1)[1].strip()
            elif low.startswith("http-user-agent="):
                ua = opt.split("=", 1)[1].strip()
        elif line.startswith("#EXTHTTP:"):
            try:
                j = json.loads(line.split(":", 1)[1])
                ref = j.get("referrer") or j.get("Referer") or ref
                ua = j.get("user-agent") or j.get("User-Agent") or ua
            except Exception:
                pass
        elif line and not line.startswith("#"):
            if name:
                url = urljoin(base_url, line)
                host = urlsplit(url).netloc.lower()
                if url.startswith("http") and not any(
                        d in host for d in ("youtube.com", "youtu.be", "twitch.tv")):
                    entries.append(Entry(name=name, url=url, group=group,
                                         tvg_id=attrs.get("tvg-id", ""),
                                         tvg_country=attrs.get("tvg-country", ""),
                                         logo=attrs.get("tvg-logo", ""),
                                         referrer=ref, ua=ua, source=source, score=score))
            name, attrs, group, ref, ua = None, {}, "", "", ""
    return entries


def fetch_playlist(url, source, score, force=False):
    try:
        r = _get(url, timeout=25)
        if r.status_code != 200:
            return []
        host = urlsplit(url).netloc.lower()
        if not force and not host.endswith(("githubusercontent.com", "github.io")):
            lm = r.headers.get("Last-Modified")
            if lm:
                try:
                    dt = parsedate_to_datetime(lm)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    if dt < CUTOFF - timedelta(days=7):
                        return []
                except Exception:
                    pass
        text = r.text
        if "#EXTINF" not in text[:4096]:
            return []
        return parse_m3u(text, url, source, score)
    except Exception:
        return []


# ---------- фильтр ----------
SPORT_RE = re.compile(
    r"спорт|sport|матч|match\b|футбол|football|хоккей|hockey|теннис|tennis|"
    r"баскетбол|basketball|волейбол|volleyball|бокс|boxing|боец|fight\b|ufc|mma\b|"
    r"кхл|khl|нба|nba|рпл|epl\b|ставки|betting|fonbet|винлайн|winline|"
    r"экстрим|extreme|конный|старт\b|отрыв", re.I)
ADULT_RE = re.compile(r"xxx|porn|порно|эротик|erotic|adult|playboy|hustler|brazzers|секс", re.I)
SHOP_RE = re.compile(r"телемагазин|магазин на диване|shopping|shop\b|ювелир|qvc\b|hsn\b", re.I)
SERIES_RE = re.compile(r"\b(?:сериал(?:ы|а)?|series|serials?)\b", re.I)
INDIAN_ASIAN_RE = re.compile(
    r"индийск|india\b|indian\b|indiysk|indiisk|hindi\b|болливуд|bollywood|азиат|"
    r"(?<![а-яё])ази[яи](?![а-яё])|asian\b|asia\b|"
    r"дорам|dorama|аниме|anime\b|китай|china\b|chinese\b|япон|japan\b|"
    r"japanese\b|коре[яй]|korean\b", re.I)
RADIO_RE = re.compile(
    r"радио|radio\b|fm\b|am\b|вещание|эфир|frequency|"
    r"вести fm|говори[т]? москва|эхо москвы|маяк|серебряный дождь|наше радио|"
    r"европа плюс|хит fm|русское радио|ретро fm|авторадио|юмор fm|энергия", re.I)
UKR_CHARS = set("іїєґІЇЄҐ")
OTHER_RE = re.compile(
    r"украин|украї|беларус|belarus|казах|kazakh|moldov|молдов|armen|армян|"
    r"грузи|georg|azerb|азерб|узбек|uzbek|turkmen|kyrgyz|кыргыз|таджик|"
    r"lithuan|latvi|eston|эстон|латви|литв|америк|german|deutsch|франц|france|"
    r"итал|ital|испан|espa|турец|турци|turk|израил|israel|индия|india\b|"
    r"китай|china|япон|japan|коре|korea|польш|poland|серб|serbi|болгар|bulgar|"
    r"румын|romani|венгр|hungar|чех|czech|словак|slovak|грец|greece", re.I)
CODE_RE = re.compile(r"\b(ua|by|kz|am|ge|az|uz|md|lt|lv|ee|us|uk|de|fr|tr|il|pl|ro|bg|rs|it|es|cn|jp|kr)\b")
RU_GROUP_RE = re.compile(r"\bru\b|russia|россия|русск", re.I)
RU_FLAG = "\U0001F1F7\U0001F1FA"
RU_WHITELIST = ("первый канал", "россия 1", "россия 24", "россия к", "россия культура",
                "нтв", "твц", "тв центр", "рен тв", "рен-тв", "стс", "тнт",
                "пятый канал", "звезда", "отр", "культура", "домашний", "тв-3", "тв3",
                "пятница", "муз-тв", "муз тв", "карусель", "2x2", "рбк", "известия",
                "дождь", "настоящее время", "спас", "союз", "тнв", "москва 24",
                "москва доверие", "лен тв", "лен24", "78 канал", "47 канал",
                "санкт-петербург", "крым 24", "большая азия", "вместе-рф", "соловьёв")


def is_ru(e):
    if e.tvg_country:
        return e.tvg_country.upper() == "RU"
    ch = CH.get(base_id(e.tvg_id))
    if ch:
        return ch.get("country") == "RU"
    n, g = e.name.lower(), e.group.lower()
    if RU_FLAG in e.name or RU_GROUP_RE.search(e.group):
        return True
    if UKR_CHARS & set(e.name):
        return False
    if OTHER_RE.search(n + " " + g) or CODE_RE.search(g):
        return False
    if any(w in n for w in RU_WHITELIST):
        return True
    if STRICT_RU:
        return False
    return bool(re.search(r"[а-яё]", n))


def keep(e):
    text = e.name + " " + e.group + " " + e.tvg_id
    if INDIAN_ASIAN_RE.search(text):
        return False
    if SPORT_RE.search(text) or ADULT_RE.search(text):
        return False
    if EXCLUDE_SHOP and SHOP_RE.search(text):
        return False
    if RADIO_RE.search(text):
        return False
    if RADIO_RE.search(e.tvg_id):
        return False
    if re.match(r"Канал \d+$", e.name) and "kinopremiera" in e.tvg_id:
        return False
    ch = CH.get(base_id(e.tvg_id))
    if ch and ch.get("is_nsfw"):
        return False
    return is_viju_channel(e.name) or is_ru(e)


# ---------- дедупликация ----------
def url_key(u):
    s = urlsplit(u.strip())
    q = [(k, v) for k, v in parse_qsl(s.query) if not k.lower().startswith("utm_")]
    return urlunsplit((s.scheme.lower(), s.netloc.lower(), s.path, urlencode(q), ""))


def name_key(n):
    n = n.lower()
    n = re.sub(r"\b(fhd|hd|sd|uhd|4k|hevc|h265|h264|1080p?|720p?|576p?|orig)\b|\+\d+", " ", n)
    n = re.sub(r"\[geo-blocked\]|\[not 24/7\]|\(1080p\)|\(720p\)|\(sd\)", "", n)
    n = re.sub(r"[^a-zа-яё0-9]+", "", n)
    return n


def dedup_by_name(entries):
    seen = {}
    for e in sorted(entries, key=lambda x: -x.score):
        key = name_key(e.name)
        if key not in seen or e.score > seen[key].score:
            seen[key] = e
    return list(seen.values())


def quality_bonus(e):
    b = 1 if e.url.startswith("https") else 0
    if re.search(r"fhd|1080", e.name, re.I):
        b += 2
    elif re.search(r"\bhd\b|720", e.name, re.I):
        b += 1
    return b


# ---------- проверка живых потоков ----------
async def stream_ok(session, url, headers, depth=0):
    async with session.get(url, headers=headers, allow_redirects=True,
                           proxy=PROXY, ssl=False) as r:
        if r.status >= 400:
            return False
        chunk = await r.content.read(65536)
        if not chunk:
            return False
        head = chunk.lstrip()[:200].lower()
        if head.startswith((b"<html", b"<!doctype", b"<?xml", b"{")):
            return False
        if b"#extm3u" in chunk[:1024].lower():
            if depth >= 3:
                return False
            text = chunk.decode("utf-8", "ignore")
            lines = [l.strip() for l in text.splitlines()
                     if l.strip() and not l.startswith("#")]
            if not lines:
                return False
            nxt = urljoin(url, lines[0])
            if "#EXT-X-STREAM-INF" in text:
                return await stream_ok(session, nxt, headers, depth + 1)
            async with session.get(nxt, headers=headers, allow_redirects=True,
                                   proxy=PROXY, ssl=False) as sr:
                if sr.status >= 400:
                    return False
                data = await sr.content.read(32768)
                return len(data) > 0 and not data.lstrip()[:15].lower().startswith(b"<html")
        return len(chunk) >= 512


async def video_decodable(url, headers, ffmpeg_sem):
    ffmpeg_headers = ""
    for name, value in headers.items():
        value = str(value).replace("\r", "").replace("\n", "")
        ffmpeg_headers += f"{name}: {value}\r\n"
    command = [
        FFMPEG, "-nostdin", "-hide_banner", "-loglevel", "error",
        "-headers", ffmpeg_headers, "-i", url,
        "-t", str(FFMPEG_SECONDS), "-map", "0:v:0",
        "-an", "-sn", "-dn", "-f", "null", "-",
    ]

    async with ffmpeg_sem:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL)
        try:
            await asyncio.wait_for(process.wait(), timeout=FFMPEG_TIMEOUT)
        except asyncio.TimeoutError:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()
            return False
    return process.returncode == 0


async def inspect_subscription_screen(url, headers, ffmpeg_sem):
    ffmpeg_headers = ""
    for name, value in headers.items():
        value = str(value).replace("\r", "").replace("\n", "")
        ffmpeg_headers += f"{name}: {value}\r\n"
    with tempfile.TemporaryDirectory(prefix="iptv-ocr-") as temp_dir:
        frame_path = Path(temp_dir) / "frames.jpg"
        command = [
            FFMPEG, "-nostdin", "-hide_banner", "-loglevel", "error",
            "-headers", ffmpeg_headers, "-i", url,
            "-t", str(OCR_SAMPLE_SECONDS), "-map", "0:v:0",
            "-vf", "fps=1,scale=480:-2,tile=3x1", "-frames:v", "1",
            "-q:v", "4", "-an", "-sn", "-dn", str(frame_path),
        ]

        async with ffmpeg_sem:
            process = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE)
            try:
                _, stderr = await asyncio.wait_for(
                    process.communicate(), timeout=FFMPEG_TIMEOUT)
            except asyncio.TimeoutError:
                if process.returncode is None:
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass
                await process.communicate()
                return False, None
            if process.returncode != 0 or not frame_path.is_file():
                return False, None

            ocr = None
            try:
                ocr = await asyncio.create_subprocess_exec(
                    TESSERACT, str(frame_path), "stdout", "-l", "rus+eng",
                    "--psm", "11",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env={**os.environ, "OMP_THREAD_LIMIT": "1"})
                stdout, stderr = await asyncio.wait_for(
                    ocr.communicate(), timeout=OCR_TIMEOUT)
                if ocr.returncode != 0:
                    detail = stderr.decode("utf-8", "replace").strip()
                    raise RuntimeError(detail or "tesseract exited unsuccessfully")
            except (OSError, RuntimeError, asyncio.TimeoutError) as exc:
                if ocr and ocr.returncode is None:
                    try:
                        ocr.kill()
                    except ProcessLookupError:
                        pass
                    await ocr.communicate()
                log(f"OCR: распознавание не удалось для потока ({str(exc)[:120]}), канал оставлен")
                return True, None

        text = stdout.decode("utf-8", "replace").casefold().replace("ё", "е")
        text = re.sub(r"\s+", " ", text)
        return True, has_access_notice(text)


def has_access_notice(text):
    return bool(SUBSCRIPTION_NOTICE_RE.search(text)
                or ACCESS_NOTICE_RE.search(text)
                or PACKAGE_ACCESS_NOTICE_RE.search(text)
                or TRICOLOR_ACCESS_NOTICE_RE.search(text))


def verify_tesseract():
    if not TESSERACT:
        raise RuntimeError(
            "Tesseract не найден. Установите tesseract-ocr и tesseract-ocr-rus.")
    try:
        result = subprocess.run(
            [TESSERACT, "--list-langs"], check=True, capture_output=True,
            text=True, timeout=10)
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"Не удалось проверить Tesseract: {exc}") from exc
    languages = set(result.stdout.splitlines())
    missing = {"eng", "rus"} - languages
    if missing:
        raise RuntimeError(
            "В Tesseract отсутствуют языки: " + ", ".join(sorted(missing)) +
            ". Установите tesseract-ocr-eng и tesseract-ocr-rus.")


async def check_entry(e, sem, host_sems, ffmpeg_sem, session):
    host = urlsplit(e.url).netloc
    hs = host_sems.setdefault(host, asyncio.Semaphore(3))
    async with sem, hs:
        variants = [
            {"User-Agent": e.ua or VLC_UA, **({"Referer": e.referrer} if e.referrer else {})},
            {"User-Agent": VLC_UA},
        ]
        for headers in variants:
            try:
                if await stream_ok(session, e.url, headers):
                    video_ok, subscription_screen = await inspect_subscription_screen(
                        e.url, headers, ffmpeg_sem)
                    if not video_ok:
                        if not await video_decodable(e.url, headers, ffmpeg_sem):
                            continue
                        return True
                    if subscription_screen:
                        log(f"исключён экран продления подписки: {e.name}")
                        return False
                    return True
            except Exception:
                pass
            await asyncio.sleep(0.5)
        return False


async def check_all(entries):
    sem = asyncio.Semaphore(CONCURRENCY)
    ffmpeg_sem = asyncio.Semaphore(FFMPEG_CONCURRENCY)
    host_sems = {}
    done = 0
    timeout = aiohttp.ClientTimeout(total=TIMEOUT)
    conn = aiohttp.TCPConnector(limit=CONCURRENCY * 2, ttl_dns_cache=300)

    async def worker(e):
        nonlocal done
        ok = await check_entry(e, sem, host_sems, ffmpeg_sem, session)
        done += 1
        if done % 200 == 0:
            log(f"проверка: {done}/{len(entries)}")
        return ok

    async with aiohttp.ClientSession(timeout=timeout, connector=conn) as session:
        results = await asyncio.gather(*(worker(e) for e in entries), return_exceptions=True)
    return [e for e, r in zip(entries, results) if r is True]


# ---------- запись результата ----------
CAT_RU = {"news": "Новости", "movies": "Кино", "series": "Кино", "classic": "Кино",
          "general": "Общие", "entertainment": "Развлекательные", "comedy": "Развлекательные",
          "kids": "Детские", "animation": "Детские", "family": "Детские",
          "documentary": "Познавательные", "science": "Познавательные",
          "education": "Познавательные", "culture": "Культура", "music": "Музыка",
          "lifestyle": "Лайфстайл", "cooking": "Лайфстайл", "travel": "Лайфстайл",
          "outdoor": "Лайфстайл", "auto": "Лайфстайл", "religion": "Религия",
          "business": "Деловые", "legislative": "Государственные", "weather": "Погода"}
CAT_ORDER = ["Новости", "Кино", "Общие", "Развлекательные", "Познавательные",
             "Детские", "Музыка", "Культура", "Лайфстайл", "Деловые",
             "Государственные", "Религия", "Погода", "Прочее"]


def category(e):
    ch = CH.get(base_id(e.tvg_id))
    if ch and ch.get("categories"):
        return CAT_RU.get(ch["categories"][0], "Прочее")
    g = (e.group + " " + e.name).lower()
    if re.search(r"кино|movie|film|cinema|сериал", g):
        return "Кино"
    if re.search(r"детск|kids|мульт|cartoon", g):
        return "Детские"
    if re.search(r"познават|discover|history|истор|природ|наука|science|documentary", g):
        return "Познавательные"
    if re.search(r"музык|music|муз", g):
        return "Музыка"
    if re.search(r"развлек|entertain", g):
        return "Развлекательные"
    if re.search(r"новост|news|вести|24\b", g):
        return "Новости"
    if re.search(r"культура|culture", g):
        return "Культура"
    return "Общие"


GENERAL_CHANNEL_RE = re.compile(
    r"^(?:первый(?: канал)?|россия[-\s]?1|russia[-\s]?1|нтв|ntv)"
    r"(?:\s+(?:[+-]\d+|hd|sd|fhd|uhd|4k|50|60|европа|europe|"
    r"\([^)]*\)|\[[^]]*\]))*$",
    re.I)


def general_channel_family(name):
    name = name.strip().lower()
    if re.match(r"^(?:первый(?: канал)?|first channel)\b", name):
        return "первый канал"
    if re.match(r"^(?:россия[-\s]?1|russia[-\s]?1)\b", name):
        return "россия 1"
    if re.match(r"^(?:нтв|ntv)\b", name):
        return "нтв"
    return ""


def dedup_channels(entries):
    chosen = {}
    for e in entries:
        family = general_channel_family(e.name) if category(e) == "Общие" else ""
        key = ("general", family) if family else ("name", name_key(e.name))
        if family:
            shifted = bool(re.search(r"\+\s*\d+", e.name))
            localized = bool(re.search(r"[\[(].+[\])]", e.name))
            rank = (not shifted, not localized, e.score, quality_bonus(e))
        else:
            rank = (e.source == "history", e.score, quality_bonus(e))
        if key not in chosen or rank > chosen[key][0]:
            chosen[key] = (rank, e)
    return [item[1] for item in chosen.values()]


def keep_requested_channel(e):
    ch = CH.get(base_id(e.tvg_id))
    is_ntv_plus = is_ntv_plus_channel(e.name)
    is_viju = is_viju_channel(e.name)
    if not (is_ntv_plus or is_viju) and SERIES_RE.search(
            e.name + " " + e.group + " " + e.tvg_id):
        return False
    if not (is_ntv_plus or is_viju) and ch and "series" in (ch.get("categories") or []):
        return False
    channel_category = category(e)
    if is_ntv_plus or is_viju or channel_category == "Кино":
        return True
    return (channel_category == "Общие"
            and bool(GENERAL_CHANNEL_RE.fullmatch(e.name.strip())))


PACKAGE_PREFIXES = (
    "100%", "ANTENNA", "CineMan", "Liberty", "MM", "VF", "VB",
    "КАДР", "Кинопремьера", "Кинозалы", "Триколор", "StrahTV",
)
NTV_PLUS_CHANNEL_RE = re.compile(
    r"^(?:кинопремьера|кинохит|киномикс|киносвидание|мужское\s+кино|"
    r"киносемья|кинокомедия|киносерия|кино\s*ужас|кино\s*тв|"
    r"наше\s+новое\s+кино|родное\s+кино|настоящее\s+страшное\s+телевидение|"
    r"нств|нтв\s+хит|нтв\s+сериал)$",
    re.I)
CHANNEL_QUALITY_SUFFIX_RE = re.compile(
    r"\s*(?:[-–—]\s*)?(?:fhd|uhd|hd|sd|4k|1080p?|720p|orig(?:inal)?)\s*$",
    re.I)
CHANNEL_ALIAS_SUFFIX_RE = re.compile(r"\s*\(нств\)\s*$", re.I)
VIJU_CHANNEL_NAMES = {
    name_key(name) for name in (
        "viju TV1000",
        "viju TV1000 Action",
        "viju TV1000 русское",
        "viju TV1000 russkoe",
        "viju TV1000 Romantica",
        "viju TV1000 Новелла",
        "viju+ Premiere",
        "viju+ Megahit",
        "viju+ Comedy",
        "viju+ Serial",
        "viju Explore",
        "viju History",
        "viju Nature",
        "viju+ Planet",
        "Da Vinci",
    )
}


def is_ntv_plus_channel(name):
    canonical = name.strip()
    while True:
        normalized = CHANNEL_ALIAS_SUFFIX_RE.sub("", canonical).strip()
        normalized = CHANNEL_QUALITY_SUFFIX_RE.sub("", normalized).strip()
        if normalized == canonical:
            break
        canonical = normalized
    return bool(NTV_PLUS_CHANNEL_RE.fullmatch(canonical))


def is_viju_channel(name):
    return name_key(name) in VIJU_CHANNEL_NAMES


def channel_memory_key(e):
    channel_id = base_id(e.tvg_id).strip().casefold()
    if channel_id:
        return f"id:{channel_id}"
    return f"name:{name_key(e.name)}"


def playlist_group(e, new_channel_keys=None):
    if is_viju_channel(e.name):
        return "Киноканалы viju TV1000"
    if new_channel_keys and channel_memory_key(e) in new_channel_keys:
        return "Новые каналы"
    if is_ntv_plus_channel(e.name):
        return "НТВ+"
    channel_category = category(e)
    if channel_category == "Кино":
        for prefix in PACKAGE_PREFIXES:
            if e.name.casefold().startswith(prefix.casefold()):
                return f"Кино / {prefix}"
    return channel_category


def write_m3u(path, entries, with_epg=True, new_channel_keys=None):
    lines = ["#EXTM3U" + (f' url-tvg="{EPG_URL}"' if with_epg and EPG_URL else "")]
    for e in entries:
        attrs = ""
        if e.tvg_id:
            attrs += f' tvg-id="{e.tvg_id}"'
        logo = e.logo or LOGOS.get(base_id(e.tvg_id), "")
        if logo:
            attrs += f' tvg-logo="{logo}"'
        lines.append(
            f'#EXTINF:-1{attrs} group-title="{playlist_group(e, new_channel_keys)}",{e.name}')
        if e.referrer:
            lines.append(f"#EXTVLCOPT:http-referrer={e.referrer}")
        if e.ua:
            lines.append(f"#EXTVLCOPT:http-user-agent={e.ua}")
        lines.append(e.url)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def load_channel_memory():
    path = DATA_DIR / "channels.json"
    if path.exists():
        memory = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(memory, dict):
            raise ValueError(f"Некорректный формат памяти каналов: {path}")
        return memory

    memory = {}
    if OUT_FILE.exists():
        previous = parse_m3u(OUT_FILE.read_text(encoding="utf-8"), "", "history", 5)
        for e in previous:
            memory[channel_memory_key(e)] = {
                "name": e.name,
                "first_seen": "baseline",
                "last_seen": "baseline",
            }
    return memory


def save_channel_memory(memory):
    path = DATA_DIR / "channels.json"
    path.write_text(json.dumps(memory, ensure_ascii=False, indent=1) + "\n",
                    encoding="utf-8")


def save_history(candidates, alive):
    path = DATA_DIR / "history.json"
    old = {}
    if path.exists():
        try:
            old = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            old = {}
    ok_urls = {url_key(e.url) for e in alive}
    stamp = NOW.strftime("%Y-%m-%d")
    for e in candidates:
        k = url_key(e.url)
        rec = old.get(k, {})
        rec["name"] = e.name
        rec["last_check"] = stamp
        if k in ok_urls:
            rec["last_ok"] = stamp
        old[k] = rec
    limit = (NOW - timedelta(days=45)).strftime("%Y-%m-%d")
    old = {k: v for k, v in old.items() if v.get("last_check", "") >= limit}
    path.write_text(json.dumps(old, ensure_ascii=False, indent=1), encoding="utf-8")


# ---------- главный сценарий ----------
def collect_candidates():
    t0 = time.time()
    stats = {}
    seed_entries = load_iptv_org()

    hist_entries = []
    if OUT_FILE.exists():
        hist_entries = parse_m3u(OUT_FILE.read_text(encoding="utf-8"), "", "history", 5)
    stats["вчерашние рабочие"] = len(hist_entries)

    manual = load_manual()
    m_direct, m_repos, m_pages = split_urls(manual)
    md2, mr2, m_inline = mine_pages(m_pages, limit=500)
    m_direct += md2
    m_repos |= mr2
    stats["ручных источников"] = len(manual)

    links = search_all()
    direct, repos_web, pages = split_urls(links)
    more_direct, more_repos, inline = mine_pages(pages)
    direct += more_direct
    repos = github_repos(repos_web | more_repos | m_repos, forced=m_repos)
    gh_manual = github_playlists({k: v for k, v in repos.items() if k in m_repos}, "github ручные")
    gh_lists = github_playlists({k: v for k, v in repos.items() if k not in m_repos}, "github поиск")

    ordered = ([(u, "manual", 6, True) for u in m_direct]
               + [(u, "manual", 6, True) for u in gh_manual]
               + [(u, "seed", 3, False) for u in SEED_PLAYLISTS]
               + [(u, "github", 3, False) for u in gh_lists[:100]]
               + [(u, "web", 1, False) for u in direct[:80]])
    playlist_urls, seen = [], set()
    for u, src, sc, force in ordered:
        k = url_key(u)
        if k not in seen:
            seen.add(k)
            playlist_urls.append((u, src, sc, force))

    entries = list(seed_entries) + list(hist_entries)
    for u, plain in m_inline:
        entries += parse_m3u(plain, u, "manual", 6)
    for u, plain in inline:
        entries += parse_m3u(plain, u, "web", 1)
    with ThreadPoolExecutor(max_workers=8) as pool:
        for part in pool.map(lambda x: fetch_playlist(*x), playlist_urls):
            entries += part
    stats["плейлистов скачано"] = len(playlist_urls)
    stats["каналов собрано"] = len(entries)

    filtered = [e for e in entries if keep(e) and keep_requested_channel(e)]
    stats["после фильтра Россия, кино и выбранные общие каналы"] = len(filtered)

    best = {}
    for e in filtered:
        e.score += quality_bonus(e)
        k = url_key(e.url)
        if k not in best or e.score > best[k].score:
            best[k] = e
    candidates = sorted(best.values(), key=lambda e: -e.score)[:MAX_CHECK]
    stats["уникальных URL на проверку"] = len(candidates)
    write_m3u(DATA_DIR / "merged.m3u", candidates, with_epg=False)
    (DATA_DIR / "candidates.json").write_text(
        json.dumps([asdict(e) for e in candidates], ensure_ascii=False),
        encoding="utf-8")
    (DATA_DIR / "run-stats.json").write_text(
        json.dumps({"stats": stats, "started_at": t0},
                   ensure_ascii=False),
        encoding="utf-8")
    log("сбор кандидатов завершён\n" +
        "\n".join(f"{k}: {v}" for k, v in stats.items()))


def load_entries(path):
    return [Entry(**item) for item in json.loads(path.read_text(encoding="utf-8"))]


def check_shard(shard, shard_count, output):
    if not FFMPEG:
        raise RuntimeError("FFmpeg не найден. Установите FFmpeg и повторите запуск.")
    verify_tesseract()
    candidates = load_entries(DATA_DIR / "candidates.json")
    entries = candidates[shard::shard_count]
    log(f"проверка части {shard + 1}/{shard_count}: {len(entries)} каналов")
    alive = asyncio.run(check_all(entries))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps([asdict(e) for e in alive], ensure_ascii=False),
                      encoding="utf-8")
    log(f"часть {shard + 1}/{shard_count} завершена: {len(alive)} живых потоков")


def finalize(shard_dir, shard_count):
    candidates = load_entries(DATA_DIR / "candidates.json")
    alive = []
    for shard in range(shard_count):
        alive.extend(load_entries(shard_dir / f"alive-{shard}.json"))
    run_stats = json.loads((DATA_DIR / "run-stats.json").read_text(encoding="utf-8"))
    stats = run_stats["stats"]
    stats["живых потоков"] = len(alive)

    final = dedup_channels(alive)
    channel_memory = load_channel_memory()
    new_channel_keys = {
        channel_memory_key(e) for e in final
        if channel_memory_key(e) not in channel_memory
    }
    stamp = NOW.strftime("%Y-%m-%d")
    for e in final:
        key = channel_memory_key(e)
        record = channel_memory.setdefault(
            key, {"name": e.name, "first_seen": stamp})
        record["name"] = e.name
        record["last_seen"] = stamp
    final = sorted(final,
                   key=lambda e: (CAT_ORDER.index(category(e)) if category(e) in CAT_ORDER else 99,
                                  playlist_group(e, new_channel_keys).lower(),
                                  e.name.lower()))
    stats["каналов в checked.m3u"] = len(final)

    write_m3u(OUT_FILE, final, new_channel_keys=new_channel_keys)
    save_channel_memory(channel_memory)
    save_history(candidates, alive)
    stats["минут работы"] = round((time.time() - run_stats["started_at"]) / 60, 1)
    report = "\n".join(f"{k}: {v}" for k, v in stats.items())
    (DATA_DIR / "report.txt").write_text(report + "\n", encoding="utf-8")
    log("готово\n" + report)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", nargs="?", choices=("collect", "check", "finalize"))
    parser.add_argument("--shard", type=int)
    parser.add_argument("--shards", type=int, default=4)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--shard-dir", type=Path, default=DATA_DIR)
    args = parser.parse_args()

    if args.mode == "collect":
        collect_candidates()
    elif args.mode == "check":
        if args.shard is None or not 0 <= args.shard < args.shards or args.shards < 1:
            parser.error("--shard must be between 0 and --shards - 1")
        if args.output is None:
            parser.error("--output is required in check mode")
        check_shard(args.shard, args.shards, args.output)
    elif args.mode == "finalize":
        if args.shards < 1:
            parser.error("--shards must be at least 1")
        finalize(args.shard_dir, args.shards)
    else:
        if not FFMPEG:
            raise RuntimeError("FFmpeg не найден. Установите FFmpeg и повторите запуск.")
        verify_tesseract()
        # Keep the original single-process mode for local runs.
        collect_candidates()
        candidates = load_entries(DATA_DIR / "candidates.json")
        alive = asyncio.run(check_all(candidates))
        (DATA_DIR / "alive-0.json").write_text(
            json.dumps([asdict(e) for e in alive], ensure_ascii=False),
            encoding="utf-8")
        finalize(DATA_DIR, 1)


if __name__ == "__main__":
    main()

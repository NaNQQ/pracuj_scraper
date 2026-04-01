"""
pracuj_scraper.py
Scraper ofert kurierskich (tylko paczkomaty) z pracuj.pl
Obsługiwane lokalizacje: Wrocław, Kalisz i okolice
Deployment: Railway (identyczny setup jak cbbi_bot.py)
"""

import os
import re
import json
import time
import logging
import sqlite3
import asyncio
import hashlib
from datetime import datetime, timezone
from typing import Optional

import requests
from bs4 import BeautifulSoup
from telegram import Bot
from telegram.constants import ParseMode
from apscheduler.schedulers.asyncio import AsyncIOScheduler

# ── Konfiguracja ──────────────────────────────────────────────────────────────

TOKEN    = os.environ["TG_TOKEN"]
CHAT_ID  = os.environ["TG_CHAT_ID"]
DB_PATH  = os.environ.get("DB_PATH", "seen_jobs.db")
INTERVAL = int(os.environ.get("CHECK_INTERVAL_HOURS", "3"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── Słowa kluczowe i lokalizacje ──────────────────────────────────────────────

# Oferta MUSI zawierać przynajmniej jedno słowo z każdej grupy
KEYWORDS_REQUIRED = [
    ["kurier", "dostawca", "delivery", "kierowca"],
]
KEYWORDS_PACZKOMAT = [
    "paczkomat", "inpost", "automat paczkowy", "skrytka", "last mile",
    "parcel locker", "paczkomaty",
]
# Oferty zawierające te frazy są odrzucane (doręczenia do drzwi)
KEYWORDS_EXCLUDE = [
    "doręczenia do drzwi", "door to door", "d2d", "door-to-door",
    "dostawy pod drzwi", "obsługa bloków", "wejście do budynku",
]

LOCATIONS = {
    "wrocław":       ["wrocław", "wroclaw", "dolnośląskie", "dolnoslaskie"],
    "kalisz":        ["kalisz", "wielkopolskie", "ostrów wielkopolski",
                      "ostrow wielkopolski", "pleszew", "jarocin"],
]
RADIUS_KM = 30  # promień w URL pracuj.pl

# ── URL-e do monitorowania ────────────────────────────────────────────────────
# Parametry: kw=słowo kluczowe, wp=miasto, rd=promień km, pn=numer strony
BASE_URL = "https://www.pracuj.pl/praca/{keyword};kw/{city};wp?rd={radius}&pn={page}"

SEARCH_CONFIGS = [
    # (słowo kluczowe, miasto w URL, nazwa)
    ("kurier%20paczkomat",  "wroclaw",  "Wrocław"),
    ("kurier%20inpost",     "wroclaw",  "Wrocław"),
    ("kurier%20paczkomat",  "kalisz",   "Kalisz"),
    ("kurier%20inpost",     "kalisz",   "Kalisz"),
    ("paczkomat%20kurier",  "wroclaw",  "Wrocław"),
    ("paczkomat%20kurier",  "kalisz",   "Kalisz"),
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "pl-PL,pl;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

# ── Baza danych ───────────────────────────────────────────────────────────────

def init_db(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS seen_jobs (
            id          TEXT PRIMARY KEY,
            title       TEXT,
            company     TEXT,
            location    TEXT,
            url         TEXT,
            found_at    TEXT
        )
    """)
    conn.commit()
    return conn

def is_seen(conn: sqlite3.Connection, job_id: str) -> bool:
    return bool(conn.execute(
        "SELECT 1 FROM seen_jobs WHERE id = ?", (job_id,)
    ).fetchone())

def mark_seen(conn: sqlite3.Connection, job: dict) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO seen_jobs VALUES (?,?,?,?,?,?)",
        (
            job["id"],
            job.get("title", ""),
            job.get("company", ""),
            job.get("location", ""),
            job.get("url", ""),
            datetime.now(timezone.utc).isoformat(),
        )
    )
    conn.commit()

# ── Parsowanie strony pracuj.pl ───────────────────────────────────────────────

def _extract_json_offers(html: str) -> list[dict]:
    """
    Pracuj.pl osadza dane ofert jako JSON w tagu <script id="__NEXT_DATA__">.
    Próbujemy wyciągnąć stamtąd listę ofert bez parsowania HTML.
    """
    soup = BeautifulSoup(html, "html.parser")
    script = soup.find("script", {"id": "__NEXT_DATA__"})
    if not script:
        return []
    try:
        data = json.loads(script.string)
        # Ścieżka może się zmieniać, szukamy listy z ofertami
        offers_raw = (
            data
            .get("props", {})
            .get("pageProps", {})
            .get("data", {})
            .get("jobOffers", {})
            .get("groupedOffers", [])
        )
        return offers_raw
    except (json.JSONDecodeError, AttributeError):
        return []

def _parse_offer_from_json(raw: dict) -> Optional[dict]:
    """Normalizuje jeden rekord z __NEXT_DATA__ do naszego formatu."""
    try:
        offer_id = str(raw.get("groupId") or raw.get("offers", [{}])[0].get("offerAbsoluteUri", ""))
        if not offer_id:
            return None
        # Bierz pierwsze podoferowanie (może być wiele lokalizacji)
        first = raw.get("offers", [{}])[0] if raw.get("offers") else raw
        title   = raw.get("jobTitle") or first.get("jobTitle", "Brak tytułu")
        company = raw.get("companyName") or first.get("employerName", "")
        location = (raw.get("lastPublicated") or
                    ", ".join(o.get("displayWorkplace", "") for o in raw.get("offers", [])))
        salary  = raw.get("salaryDisplayText") or first.get("salaryDisplayText", "")
        url     = first.get("offerAbsoluteUri", "")
        if not url and offer_id.startswith("http"):
            url = offer_id
        return {
            "id":       hashlib.md5(url.encode()).hexdigest() if url else offer_id,
            "title":    title,
            "company":  company,
            "location": location,
            "salary":   salary,
            "url":      url,
            "raw_text": f"{title} {company} {location}".lower(),
        }
    except Exception as e:
        log.debug(f"Błąd parsowania JSON offer: {e}")
        return None

def _parse_offers_from_html(html: str) -> list[dict]:
    """
    Fallback: parsuje HTML bezpośrednio (BeautifulSoup).
    Używany gdy __NEXT_DATA__ nie zawiera ofert.
    """
    soup = BeautifulSoup(html, "html.parser")
    results = []
    # Pracuj.pl używa data-test="default-offer" lub podobnych atrybutów
    for card in soup.find_all("div", attrs={"data-test": re.compile(r"offer")}):
        try:
            a_tag   = card.find("a", attrs={"data-test": re.compile(r"(offer-title|link)")})
            title   = a_tag.get_text(strip=True) if a_tag else ""
            url     = a_tag["href"] if a_tag and a_tag.get("href") else ""
            if url and not url.startswith("http"):
                url = "https://www.pracuj.pl" + url
            company_tag = card.find(attrs={"data-test": re.compile(r"employer")})
            company = company_tag.get_text(strip=True) if company_tag else ""
            loc_tag = card.find(attrs={"data-test": re.compile(r"work-?place|location")})
            location = loc_tag.get_text(strip=True) if loc_tag else ""
            sal_tag = card.find(attrs={"data-test": re.compile(r"salary")})
            salary  = sal_tag.get_text(strip=True) if sal_tag else ""
            if not title or not url:
                continue
            results.append({
                "id":       hashlib.md5(url.encode()).hexdigest(),
                "title":    title,
                "company":  company,
                "location": location,
                "salary":   salary,
                "url":      url,
                "raw_text": f"{title} {company} {location}".lower(),
            })
        except Exception as e:
            log.debug(f"Błąd parsowania karty HTML: {e}")
    return results

# ── Filtrowanie ───────────────────────────────────────────────────────────────

def _matches_paczkomat(offer: dict) -> bool:
    text = offer["raw_text"]
    return any(k in text for k in KEYWORDS_PACZKOMAT)

def _matches_location(offer: dict) -> bool:
    text = offer["raw_text"]
    for _loc_name, variants in LOCATIONS.items():
        if any(v in text for v in variants):
            return True
    return False

def _has_exclusion(offer: dict) -> bool:
    text = offer["raw_text"]
    return any(k in text for k in KEYWORDS_EXCLUDE)

def is_relevant(offer: dict) -> bool:
    if not _matches_paczkomat(offer):
        return False
    if not _matches_location(offer):
        return False
    if _has_exclusion(offer):
        log.info(f"[WYKLUCZONA] {offer['title']} – zawiera wykluczające frazy")
        return False
    return True

# ── Pobieranie ofert ──────────────────────────────────────────────────────────

def fetch_page(url: str, retries: int = 3, delay: float = 2.0) -> str:
    for attempt in range(retries):
        try:
            resp = requests.get(url, headers=HEADERS, timeout=20)
            if resp.status_code == 200:
                return resp.text
            if resp.status_code == 429:
                wait = delay * (2 ** attempt)
                log.warning(f"Rate limit (429), czekam {wait:.0f}s...")
                time.sleep(wait)
            else:
                log.warning(f"HTTP {resp.status_code} dla {url}")
        except requests.RequestException as e:
            log.warning(f"Błąd połączenia (próba {attempt+1}): {e}")
            time.sleep(delay)
    return ""

def scrape_all() -> list[dict]:
    all_offers: list[dict] = []
    seen_urls: set[str] = set()

    for keyword, city, city_name in SEARCH_CONFIGS:
        page = 1
        while page <= 5:  # max 5 stron na zapytanie
            url = BASE_URL.format(
                keyword=keyword,
                city=city,
                radius=RADIUS_KM,
                page=page,
            )
            log.info(f"Scrapuję: {city_name} | {keyword.replace('%20', ' ')} | str. {page}")
            html = fetch_page(url)
            if not html:
                break

            # Próba wyciągnięcia JSON z __NEXT_DATA__
            offers = _extract_json_offers(html)
            if offers:
                parsed = [_parse_offer_from_json(o) for o in offers]
                parsed = [o for o in parsed if o]
            else:
                # Fallback do parsowania HTML
                log.debug("Brak __NEXT_DATA__, używam fallback HTML parser")
                parsed = _parse_offers_from_html(html)

            if not parsed:
                log.info(f"  → Brak ofert na stronie {page}, kończę paginację")
                break

            new_count = 0
            for offer in parsed:
                if offer["url"] not in seen_urls:
                    seen_urls.add(offer["url"])
                    all_offers.append(offer)
                    new_count += 1

            log.info(f"  → {new_count} unikalnych ofert ze strony {page}")
            page += 1
            time.sleep(1.5)  # grzeczny opóźnienie między stronami

    log.info(f"Łącznie pobranych ofert (przed filtrem): {len(all_offers)}")
    return all_offers

# ── Formatowanie wiadomości Telegram ─────────────────────────────────────────

def format_message(offer: dict) -> str:
    salary_line = f"\n💰 *Wynagrodzenie:* {offer['salary']}" if offer.get("salary") else ""
    company_line = f"\n🏢 {offer['company']}" if offer.get("company") else ""
    location_line = f"\n📍 {offer['location']}" if offer.get("location") else ""
    return (
        f"🚚 *Nowa oferta – kurier paczkomat*\n"
        f"━━━━━━━━━━━━━━━━\n"
        f"📋 *{offer['title']}*"
        f"{company_line}"
        f"{location_line}"
        f"{salary_line}\n"
        f"🔗 [Zobacz ofertę]({offer['url']})"
    )

# ── Główna pętla ──────────────────────────────────────────────────────────────

async def check_and_notify(conn: sqlite3.Connection, bot: Bot) -> None:
    log.info("=== Uruchamiam sprawdzanie ofert ===")
    start = time.time()
    all_offers = scrape_all()
    relevant  = [o for o in all_offers if is_relevant(o)]
    new_offers = [o for o in relevant if not is_seen(conn, o["id"])]

    log.info(
        f"Wyniki: {len(all_offers)} pobranych → "
        f"{len(relevant)} pasujących → {len(new_offers)} nowych"
    )

    for offer in new_offers:
        msg = format_message(offer)
        try:
            await bot.send_message(
                chat_id=CHAT_ID,
                text=msg,
                parse_mode=ParseMode.MARKDOWN,
                disable_web_page_preview=False,
            )
            mark_seen(conn, offer)
            log.info(f"[WYSŁANO] {offer['title']} @ {offer['location']}")
            await asyncio.sleep(0.5)  # nie spamuj API Telegrama
        except Exception as e:
            log.error(f"Błąd wysyłania do Telegrama: {e}")

    elapsed = time.time() - start
    log.info(f"=== Gotowe w {elapsed:.1f}s ===\n")

async def main() -> None:
    conn = init_db(DB_PATH)
    bot  = Bot(TOKEN)

    # Test połączenia
    me = await bot.get_me()
    log.info(f"Bot zalogowany jako @{me.username}")

    # Uruchom od razu przy starcie
    await check_and_notify(conn, bot)

    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        check_and_notify,
        "interval",
        hours=INTERVAL,
        kwargs={"conn": conn, "bot": bot},
    )
    scheduler.start()
    log.info(f"Scheduler uruchomiony – sprawdzanie co {INTERVAL}h")

    # Trzymaj proces żywym
    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(main())

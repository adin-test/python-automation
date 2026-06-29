"""
Airline Quality Data Pipeline
Pulls data from:
  1. Aviationstack API  — on-time, cancellations, routes
  2. FlightSeatMap      — seat pitch & width (scrape)
  3. Skytrax            — overall score & wifi rating (scrape)
  4. Aviation Safety Network — safety incidents (scrape)

Merges everything by IATA code and saves to airline_quality.csv
"""

import datetime
import json
import math
import os
import re
import time

import requests
from bs4 import BeautifulSoup
import pandas as pd

# ── CONFIG ────────────────────────────────────────────────────────────────────
# API keys are loaded from environment variables.
# Set them once in your terminal before running:
#
#   Windows (Command Prompt):
#     set AVIATIONSTACK_KEY=your_key
#     set CLAUDE_API_KEY=sk-ant-...
#     set APIFY_TOKEN=apify_api_...
#
#   Windows (PowerShell):
#     $env:AVIATIONSTACK_KEY="your_key"
#     $env:CLAUDE_API_KEY="sk-ant-..."
#     $env:APIFY_TOKEN="apify_api_..."
#
#   Mac / Linux:
#     export AVIATIONSTACK_KEY=your_key
#     export CLAUDE_API_KEY=sk-ant-...
#     export APIFY_TOKEN=apify_api_...
#
# Or create a .env file in the same folder as this script:
#   AVIATIONSTACK_KEY=your_key
#   CLAUDE_API_KEY=sk-ant-...
#   APIFY_TOKEN=apify_api_...

# Load .env file if it exists (no extra packages needed)
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
if os.path.exists(_env_path):
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

AVIATIONSTACK_KEY = os.environ.get("AVIATIONSTACK_KEY", "")
CLAUDE_API_KEY    = os.environ.get("CLAUDE_API_KEY", "")
APIFY_TOKEN       = os.environ.get("APIFY_TOKEN", "")

# Validate on startup
_missing = [k for k, v in {
    "AVIATIONSTACK_KEY": AVIATIONSTACK_KEY,
    "CLAUDE_API_KEY":    CLAUDE_API_KEY,
    "APIFY_TOKEN":       APIFY_TOKEN,
}.items() if not v]
if _missing:
    print(f"⚠️  Missing env vars: {', '.join(_missing)}")
    print("   Some data sources will be skipped.")
    print()

# Search date — set ~4 weeks ahead for representative pricing
SEARCH_DATE = (datetime.date.today() + datetime.timedelta(weeks=4)).strftime("%Y-%m-%d")

HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/120.0.0.0 Safari/537.36"}

# Airlines to track — loaded from airlines.csv next to this script.
# Required columns: airline_name, iata_code
# Optional columns: skytrax_slug, seatmaps_slug, wikipedia_slug
#   Leave a slug blank to have it auto-derived from the airline name/IATA code.
#
# Slug derivation rules (mirrors the conventions used by each site):
#   skytrax_slug   → lowercase name, spaces → hyphens  e.g. "turkish-airlines"
#   seatmaps_slug  → "<iata_lower>-<slug>"             e.g. "tk-turkish-airlines"
#   wikipedia_slug → title-cased name, spaces → _      e.g. "Turkish_Airlines"

def _derive_slugs(name: str, iata: str, skytrax: str, seatmaps: str, wiki: str):
    base = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    skytrax  = skytrax  or base
    seatmaps = seatmaps or f"{iata.lower()}-{base}"
    wiki     = wiki     or name.replace(" ", "_")
    return skytrax, seatmaps, wiki


_csv_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "airlines.csv")
if not os.path.exists(_csv_path):
    raise FileNotFoundError(
        f"airlines.csv not found at {_csv_path}\n"
        "Create it with columns: airline_name, iata_code, "
        "skytrax_slug, seatmaps_slug, wikipedia_slug"
    )

_airlines_df = pd.read_csv(_csv_path, dtype=str).fillna("")
AIRLINES = []
for _, _r in _airlines_df.iterrows():
    _name   = _r["airline_name"].strip()
    _iata   = _r["iata_code"].strip()
    _sky, _fsm, _wiki = _derive_slugs(
        _name, _iata,
        _r.get("skytrax_slug", "").strip(),
        _r.get("seatmaps_slug", "").strip(),
        _r.get("wikipedia_slug", "").strip(),
    )
    AIRLINES.append((_name, _iata, _sky, _fsm, _wiki))

print(f"Loaded {len(AIRLINES)} airlines from airlines.csv")

DELAY = 2   # seconds between scrape requests (be polite)

# ── HELPERS ───────────────────────────────────────────────────────────────────
def haversine_km(lat1, lon1, lat2, lon2):
    """Calculate great-circle distance between two airports in km."""
    R = 6371
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi/2)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlam/2)**2
    return round(2 * R * math.asin(math.sqrt(a)), 0)

# Airport coordinates cache to avoid repeat API calls
_airport_cache = {}

def get_airport_coords(iata_code):
    """Fetch airport lat/lon from Aviationstack. Returns (lat, lon) or None."""
    if iata_code in _airport_cache:
        return _airport_cache[iata_code]
    if not AVIATIONSTACK_KEY:
        return None
    try:
        r = requests.get(
            "http://api.aviationstack.com/v1/airports",
            params={"access_key": AVIATIONSTACK_KEY, "iata_code": iata_code},
            timeout=15
        )
        r.raise_for_status()
        data = r.json().get("data", [])
        if data:
            coords = (float(data[0]["latitude"]), float(data[0]["longitude"]))
            _airport_cache[iata_code] = coords
            return coords
    except Exception:
        pass
    _airport_cache[iata_code] = None
    return None

# ── 1. AVIATIONSTACK ──────────────────────────────────────────────────────────
def fetch_aviationstack(iata_code: str) -> dict:
    """
    Fetch recent landed flights for an airline and compute
    on-time rate, cancellation rate, average delay.
    Basic plan: 3-month history, 10 000 req/mo.
    """
    print(f"  [Aviationstack] {iata_code} ...", end=" ")

    if not AVIATIONSTACK_KEY:
        print("SKIPPED (no key)")
        return {"on_time_rate": None, "cancellation_rate": None, "avg_delay_mins": None}

    try:
        url = "http://api.aviationstack.com/v1/flights"
        params = {
            "access_key": AVIATIONSTACK_KEY,
            "airline_iata": iata_code,
            "flight_status": "landed",
            "limit": 100,
        }
        # Retry up to 3 times with increasing timeout
        r = None
        for attempt in range(3):
            try:
                r = requests.get(url, params=params, timeout=30 * (attempt + 1))
                r.raise_for_status()
                break
            except requests.exceptions.Timeout:
                if attempt < 2:
                    print(f"timeout, retrying...", end=" ")
                    time.sleep(5)
                else:
                    raise
        flights = r.json().get("data", [])

        if not flights:
            print("no data")
            return {"on_time_rate": None, "cancellation_rate": None, "avg_delay_mins": None}

        delays, on_time, cancelled = [], 0, 0
        for f in flights:
            dep = f.get("departure", {})
            status = f.get("flight_status", "")

            if status == "cancelled":
                cancelled += 1
                continue

            delay = dep.get("delay") or 0   # minutes

            delays.append(delay)
            if delay <= 15:
                on_time += 1

        total = len(flights)
        landed = total - cancelled

        result = {
            "on_time_rate":        round(on_time / landed * 100, 1) if landed else None,
            "cancellation_rate":   round(cancelled / total * 100, 1) if total else None,
            "avg_delay_mins":      round(sum(delays) / len(delays), 1) if delays else None,
        }
        print("OK")
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {"on_time_rate": None, "cancellation_rate": None, "avg_delay_mins": None}

# ── 2. SEATMAPS.COM ──────────────────────────────────────────────────────────
def parse_cabin_stats(text, cabin_label):
    """
    Given plain text from a seatmaps.com aircraft page, find pitch/width/recline
    for a given cabin (e.g. 'Economy', 'Business').
    """
    # Isolate the cabin section by finding its heading and the next heading
    pattern = rf"{cabin_label}.*?Pitch\s*(\d+).*?Width\s*(\d+).*?Recline\s*(\d+)"
    m = re.search(pattern, text, re.S | re.I)
    if m:
        return int(m.group(1)), int(m.group(2)), int(m.group(3))
    # Try without recline
    pattern2 = rf"{cabin_label}.*?Pitch\s*(\d+).*?Width\s*(\d+)"
    m2 = re.search(pattern2, text, re.S | re.I)
    if m2:
        return int(m2.group(1)), int(m2.group(2)), None
    return None, None, None

def fetch_seat_data(seatmaps_slug: str) -> dict:
    """
    Scrape economy and business seat specs from seatmaps.com.
    Fetches the airline page to discover aircraft URLs, then scrapes
    pitch, width, and recline for each aircraft and averages them.
    """
    print(f"  [Seatmaps] {seatmaps_slug} ...", end=" ")

    empty = {"avg_seat_pitch_inches": None, "avg_seat_width_inches": None,
             "avg_seat_recline_inches": None, "biz_avg_pitch_inches": None,
             "biz_avg_width_inches": None, "eco_checked_baggage_kg": None,
             "biz_checked_baggage_kg": None, "eco_cabin_baggage_pieces": None,
             "carryon_weight_kg": None, "carryon_size_cm": None,
             "checkin_window_hrs": None, "online_checkin": None}
    try:
        # Step 1: fetch airline page and extract aircraft links
        airline_url = f"https://seatmaps.com/airlines/{seatmaps_slug}/"
        r = requests.get(airline_url, headers=HEADERS, timeout=15)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")

        base = f"/airlines/{seatmaps_slug}/"
        seen = set()
        aircraft_links = []
        for a in soup.find_all("a", href=True):
            href = a["href"]
            # Must be a sub-page of the airline, not the airline page itself
            if href.startswith(base) and href != base and "?" not in href:
                full = "https://seatmaps.com" + href.rstrip("/")
                if full not in seen:
                    seen.add(full)
                    aircraft_links.append(full)

        # Step 1b: extract baggage allowance from airline page (already fetched)
        page_text_airline = soup.get_text(" ")

        eco_checked_kg = None
        biz_checked_kg = None
        eco_cabin_pieces = None

        # Economy checked baggage — e.g. "Economy Class passengers: 30 kg"
        eco_kg_match = re.search(
            r"Economy Class passengers[:\s]+(\d+)\s*kg", page_text_airline, re.I)
        if eco_kg_match:
            eco_checked_kg = int(eco_kg_match.group(1))

        # Business checked baggage — e.g. "Business Class passengers: 40 kg"
        biz_kg_match = re.search(
            r"Business Class passengers[:\s]+(\d+)\s*kg", page_text_airline, re.I)
        if biz_kg_match:
            biz_checked_kg = int(biz_kg_match.group(1))

        # Cabin baggage pieces — e.g. "Economy Class passengers - one piece"
        cabin_match = re.search(
            r"Economy Class passengers.*?(one|two|1|2)\s*piece", page_text_airline, re.I)
        if cabin_match:
            raw = cabin_match.group(1).lower()
            eco_cabin_pieces = 1 if raw in ("one", "1") else 2

        # Carry-on weight — e.g. "maximum weight limit for all classes is up to seven kg"
        carryon_weight_kg = None
        cw_match = re.search(r"weight limit.*?(\d+)\s*kg", page_text_airline, re.I)
        if cw_match:
            carryon_weight_kg = int(cw_match.group(1))
        # also try "up to X kg" pattern
        if not carryon_weight_kg:
            cw2 = re.search(r"up to\s+(\d+)\s*kg", page_text_airline, re.I)
            if cw2:
                carryon_weight_kg = int(cw2.group(1))

        # Carry-on size — e.g. "must not exceed 115 cm" (total sum)
        carryon_size_cm = None
        cs_match = re.search(r"exceed\s+(\d+)\s*cm", page_text_airline, re.I)
        if cs_match:
            carryon_size_cm = f"{cs_match.group(1)}cm total"
        # also try "55 x 38 x 20" style
        cs2 = re.search(r"(\d{2})\s*[xX×]\s*(\d{2})\s*[xX×]\s*(\d{2})\s*cm", page_text_airline)
        if cs2:
            carryon_size_cm = f"{cs2.group(1)}x{cs2.group(2)}x{cs2.group(3)}"

        # Check-in window — e.g. "Online check-in begins 48 hours before"
        checkin_window_hrs = None
        ci_match = re.search(r"check.in begins\s+(\d+)\s*hours", page_text_airline, re.I)
        if ci_match:
            checkin_window_hrs = int(ci_match.group(1))

        # Online check-in available
        online_checkin = bool(re.search(r"online check.in", page_text_airline, re.I))

        if not aircraft_links:
            print("no aircraft links found")
            return empty

        # Step 2: scrape each aircraft page
        eco_pitches, eco_widths, eco_reclines = [], [], []
        biz_pitches, biz_widths = [], []

        for url in aircraft_links[:8]:
            try:
                ar = requests.get(url, headers=HEADERS, timeout=15)
                ar.raise_for_status()
                # Get clean plain text
                page_text = BeautifulSoup(ar.text, "html.parser").get_text(" ")

                ep, ew, er = parse_cabin_stats(page_text, "Economy")
                if ep: eco_pitches.append(ep)
                if ew: eco_widths.append(ew)
                if er: eco_reclines.append(er)

                bp, bw, _ = parse_cabin_stats(page_text, "Business")
                if bp: biz_pitches.append(bp)
                if bw: biz_widths.append(bw)

                time.sleep(1)
            except Exception:
                continue

        def avg(lst):
            return round(sum(lst) / len(lst), 1) if lst else None

        result = {
            "avg_seat_pitch_inches":    avg(eco_pitches),
            "avg_seat_width_inches":    avg(eco_widths),
            "avg_seat_recline_inches":  avg(eco_reclines),
            "biz_avg_pitch_inches":     avg(biz_pitches),
            "biz_avg_width_inches":     avg(biz_widths),
            "eco_checked_baggage_kg":   eco_checked_kg,
            "biz_checked_baggage_kg":   biz_checked_kg,
            "eco_cabin_baggage_pieces": eco_cabin_pieces,
            "carryon_weight_kg":        carryon_weight_kg,
            "carryon_size_cm":          carryon_size_cm,
            "checkin_window_hrs":       checkin_window_hrs,
            "online_checkin":           online_checkin,
        }
        print(f"OK ({len(eco_pitches)} aircraft)")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return empty

# ── 3. SKYTRAX ────────────────────────────────────────────────────────────────
def fetch_skytrax(slug: str) -> dict:
    """
    Scrape per-review sub-ratings from Skytrax and average them.
    Captures: seat comfort, cabin staff, food, IFE, ground service,
    wifi/connectivity, value for money, and recommendation rate.
    """
    print(f"  [Skytrax] {slug} ...", end=" ")

    SKYTRAX_KEYS = [
        "skytrax_seat_comfort", "skytrax_cabin_staff", "skytrax_food_beverages",
        "skytrax_ife", "skytrax_ground_service", "skytrax_wifi",
        "skytrax_value_for_money", "recommend_rate_pct", "reviews_scraped",
        "_review_texts",
    ]

    try:
        url = (f"https://www.airlinequality.com/airline-reviews/{slug}"
               f"/?sortby=post_date%3ADesc&pagesize=100")
        r = requests.get(url, headers=HEADERS, timeout=15)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")

        scores = {
            "seat_comfort":    [],
            "cabin_staff":     [],
            "food_beverages":  [],
            "ife":             [],
            "ground_service":  [],
            "wifi":            [],
            "value_for_money": [],
            "recommended":     [],
        }

        def get_star_rating(review, label):
            """Count filled stars for a given label inside one review block."""
            row = review.find("td", string=re.compile(label, re.I))
            if row:
                stars_td = row.find_next_sibling("td")
                if stars_td:
                    filled = stars_td.find_all("span", class_="star fill")
                    return len(filled) if filled else None
            return None

        review_texts = []
        for review in soup.find_all("article", itemprop="review"):
            scores["seat_comfort"].append(get_star_rating(review, "Seat Comfort"))
            scores["cabin_staff"].append(get_star_rating(review, "Cabin Staff"))
            scores["food_beverages"].append(get_star_rating(review, "Food"))
            scores["ife"].append(get_star_rating(review, "Inflight Entertainment"))
            scores["ground_service"].append(get_star_rating(review, "Ground Service"))
            scores["wifi"].append(get_star_rating(review, "Wifi"))
            scores["value_for_money"].append(get_star_rating(review, "Value For Money"))

            # Recommended: look for yes/no text
            rec_td = review.find("td", string=re.compile("Recommended", re.I))
            if rec_td:
                val = rec_td.find_next_sibling("td")
                if val:
                    scores["recommended"].append(
                        1 if "yes" in val.get_text(strip=True).lower() else 0
                    )

            # Collect review body text for sentiment analysis
            body = review.find("div", itemprop="reviewBody")
            if not body:
                body = review.find("p", class_=re.compile("text|review|body", re.I))
            if body:
                text = body.get_text(" ", strip=True)
                if len(text) > 50:
                    review_texts.append(text[:300])  # cap each review at 300 chars

        def avg(lst):
            clean = [x for x in lst if x is not None]
            return round(sum(clean) / len(clean), 2) if clean else None

        rec_avg = avg(scores["recommended"])
        result = {
            "skytrax_seat_comfort":    avg(scores["seat_comfort"]),
            "skytrax_cabin_staff":     avg(scores["cabin_staff"]),
            "skytrax_food_beverages":  avg(scores["food_beverages"]),
            "skytrax_ife":             avg(scores["ife"]),
            "skytrax_ground_service":  avg(scores["ground_service"]),
            "skytrax_wifi":            avg(scores["wifi"]),
            "skytrax_value_for_money": avg(scores["value_for_money"]),
            "recommend_rate_pct":      round(rec_avg * 100, 1) if rec_avg is not None else None,
            "reviews_scraped":         len(scores["seat_comfort"]),
            "_review_texts":           review_texts,  # internal — passed to sentiment analysis
        }
        print(f"OK ({result['reviews_scraped']} reviews)")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {k: None for k in SKYTRAX_KEYS}

# ── 3b. REVIEW SENTIMENT — CLAUDE ─────────────────────────────────────────────
def fetch_sentiment(airline_name: str, review_texts: list) -> dict:
    """
    Send up to 30 Skytrax review texts to Claude Haiku and extract:
    - Overall sentiment score (1-10)
    - Top 3 praised aspects
    - Top 3 complained aspects
    - Emotional tone (warm/neutral/cold)
    - One representative passenger quote
    """
    print(f"  [Sentiment] {airline_name} ...", end=" ")

    SENTIMENT_KEYS = [
        "sentiment_score", "top_praises", "top_complaints",
        "emotional_tone", "passenger_quote"
    ]

    if not review_texts:
        print("no reviews")
        return {k: None for k in SENTIMENT_KEYS}

    if not CLAUDE_API_KEY:
        print("SKIPPED (no key)")
        return {k: None for k in SENTIMENT_KEYS}

    try:
        # Use up to 30 reviews, join them
        sample = review_texts[:30]
        combined = "\n---\n".join(sample)

        prompt = f"""Analyze these {len(sample)} passenger reviews for {airline_name}.
Return ONLY a valid JSON object with exactly these keys. No markdown, no explanation.

Keys:
- sentiment_score: overall sentiment from 1 (very negative) to 10 (very positive) (number)
- top_praises: top 3 most praised aspects, comma-separated (e.g. "friendly crew, great food, smooth boarding")
- top_complaints: top 3 most common complaints, comma-separated (e.g. "cramped seats, delayed flights, poor wifi")
- emotional_tone: one word describing the overall emotional tone ("warm", "neutral", "cold", "mixed", "frustrated", "delighted")
- passenger_quote: single most representative short quote from any review, max 100 chars

Reviews:
{combined}"""

        claude_r = None
        for attempt in range(3):
            claude_r = requests.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "Content-Type": "application/json",
                    "x-api-key": CLAUDE_API_KEY,
                    "anthropic-version": "2023-06-01",
                },
                json={
                    "model": "claude-haiku-4-5-20251001",
                    "max_tokens": 400,
                    "messages": [{"role": "user", "content": prompt}]
                },
                timeout=30
            )
            if claude_r.status_code == 529:
                wait = 30 * (attempt + 1)
                print(f"overloaded, retrying in {wait}s...", end=" ")
                time.sleep(wait)
                continue
            claude_r.raise_for_status()
            break
        else:
            raise Exception("API overloaded after 3 retries")

        response_text = claude_r.json()["content"][0]["text"].strip()
        response_text = re.sub(r"^```(?:json)?\n?|\n?```$", "", response_text.strip())
        extracted = json.loads(response_text)

        result = {k: extracted.get(k) for k in SENTIMENT_KEYS}
        print(f"OK (tone: {result.get('emotional_tone')})")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {k: None for k in SENTIMENT_KEYS}

# ── 4. AVIATION SAFETY NETWORK ────────────────────────────────────────────────
def fetch_safety(airline_name: str) -> dict:
    """
    Search ASN by airline name to find the numeric operator ID,
    then scrape accident/incident count for the last 10 years.
    ASN uses numeric IDs (e.g. var=5344) not text codes.
    """
    print(f"  [ASN] {airline_name} ...", end=" ")

    empty = {"incidents_last_10yr": None, "fatalities_last_10yr": None}

    try:
        # Step 1: search ASN operator index for the airline
        search_url = "https://aviation-safety.net/database/operator/airline.php"
        params = {"var": "", "lang": "en", "search": airline_name}
        r = requests.get(search_url, params=params, headers=HEADERS, timeout=15)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")

        # Find the operator link — look for airline name in links
        operator_url = None
        for a in soup.find_all("a", href=True):
            href = a["href"]
            text = a.get_text(strip=True)
            if "airline.php?var=" in href and airline_name.lower() in text.lower():
                operator_url = "https://aviation-safety.net" + href if href.startswith("/") else href
                break

        # Fallback: take the first result link
        if not operator_url:
            for a in soup.find_all("a", href=True):
                if "airline.php?var=" in a["href"]:
                    href = a["href"]
                    operator_url = "https://aviation-safety.net" + href if href.startswith("/") else href
                    break

        if not operator_url:
            print("not found in ASN")
            return empty

        # Step 2: fetch the operator page and count incidents
        time.sleep(1)
        r2 = requests.get(operator_url, headers=HEADERS, timeout=15)
        r2.raise_for_status()
        soup2 = BeautifulSoup(r2.text, "html.parser")

        cutoff_year = datetime.datetime.now().year - 10
        incidents_10yr, fatalities_10yr = 0, 0

        for row in soup2.find_all("tr"):
            cols = row.find_all("td")
            if len(cols) >= 3:
                year_text = cols[0].get_text(strip=True)
                fat_text  = cols[-1].get_text(strip=True)
                try:
                    year = int(year_text[:4])
                    if year >= cutoff_year:
                        incidents_10yr += 1
                        fat_clean = re.sub(r"[^\d]", "", fat_text)
                        if fat_clean:
                            fatalities_10yr += int(fat_clean)
                except ValueError:
                    continue

        result = {
            "incidents_last_10yr":  incidents_10yr,
            "fatalities_last_10yr": fatalities_10yr,
        }
        print(f"OK ({incidents_10yr} incidents)")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return empty

# ── 5. WIKIPEDIA ──────────────────────────────────────────────────────────────
def fetch_wikipedia(wiki_slug: str) -> dict:
    """
    Pull airline context data from Wikipedia's free API.
    Extracts: fleet size, destinations, alliance, hub, founded year,
    employees, and revenue from the infobox wikitext.
    No API key needed.
    """
    print(f"  [Wikipedia] {wiki_slug} ...", end=" ")

    WIKI_KEYS = ["wiki_fleet_size", "wiki_destinations", "wiki_alliance",
                 "wiki_hub", "wiki_founded_year", "wiki_employees", "wiki_revenue"]

    try:
        url = "https://en.wikipedia.org/w/api.php"
        params = {
            "action":  "query",
            "titles":  wiki_slug.replace("_", " "),
            "prop":    "revisions",
            "rvprop":  "content",
            "rvslots": "main",
            "format":  "json",
        }
        r = requests.get(url, params=params,
                         headers={"User-Agent": "airline-quality-pipeline/1.0 (research)"
                         }, timeout=15)
        r.raise_for_status()
        pages = r.json().get("query", {}).get("pages", {})
        page  = next(iter(pages.values()))
        wikitext = page.get("revisions", [{}])[0].get("slots", {}).get("main", {}).get("*", "")

        def extract(pattern, text, cast=str):
            m = re.search(pattern, text, re.I)
            if m:
                raw = re.sub(r'\[\[.*?\]\]|{{.*?}}|<.*?>', '', m.group(1)).strip()
                raw = raw.strip("|").strip()
                try:
                    return cast(raw)
                except Exception:
                    return raw
            return None

        # Fleet size — extract first number found
        fleet_raw = extract(r'fleet_size\s*=\s*([^\n|]+)', wikitext)
        fleet = None
        if fleet_raw:
            nums = re.findall(r'\d+', fleet_raw.replace(",", ""))
            fleet = int(nums[0]) if nums else None

        # Destinations
        dest_raw = extract(r'destinations\s*=\s*([^\n|]+)', wikitext)
        destinations = None
        if dest_raw:
            nums = re.findall(r'\d+', dest_raw.replace(",", ""))
            destinations = int(nums[0]) if nums else None

        # Alliance
        alliance = extract(r'alliance\s*=\s*([^\n|{}\[\]]+)', wikitext)
        if alliance:
            alliance = alliance.strip().strip("|").strip()

        # Hub
        hub = extract(r'hub\s*=\s*([^\n|]+)', wikitext)
        if hub:
            hub = re.sub(r'[\[\]{}]', '', hub).strip()[:60]

        # Founded year
        founded = extract(r'founded\s*=\s*([^\n|]+)', wikitext)
        founded_year = None
        if founded:
            fy = re.findall(r'\b(1[89]\d{2}|20\d{2})\b', founded)
            founded_year = int(fy[0]) if fy else None

        # Employees
        emp_raw = extract(r'employees\s*=\s*([^\n|]+)', wikitext)
        employees = None
        if emp_raw:
            nums = re.findall(r'[\d,]+', emp_raw)
            if nums:
                employees = int(nums[0].replace(",", ""))

        # Revenue (keep as string — currencies differ)
        revenue = extract(r'revenue\s*=\s*([^\n|]+)', wikitext)
        if revenue:
            revenue = revenue.strip()[:40]

        result = {
            "wiki_fleet_size":    fleet,
            "wiki_destinations":  destinations,
            "wiki_alliance":      alliance,
            "wiki_hub":           hub,
            "wiki_founded_year":  founded_year,
            "wiki_employees":     employees,
            "wiki_revenue":       revenue,
        }
        print("OK")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {k: None for k in WIKI_KEYS}

# ── 6. WIKIPEDIA + CLAUDE API ─────────────────────────────────────────────────
def fetch_wikipedia_claude(wiki_slug: str, airline_name: str) -> dict:
    """
    Fetches the full Wikipedia article body text, then sends it to the
    Claude API to extract structured data about seat specs, connectivity,
    cabin & service, route focus, and general context.
    """
    print(f"  [Wikipedia+Claude] {wiki_slug} ...", end=" ")

    CLAUDE_KEYS = [
        # Seat specs — economy
        "eco_legroom_inches", "eco_seat_width_inches", "eco_screen_size_inches",
        "eco_ife_system", "eco_power_usb", "eco_recline_inches",
        # Seat specs — business/first
        "biz_flat_bed", "biz_bed_length_inches", "biz_private_suite",
        # Connectivity
        "wifi_provider", "wifi_all_flights", "streaming_or_seatback",
        # Cabin & service
        "cabin_classes_count", "economy_meal_service", "lounge_access",
        # Route focus
        "route_focus",
        # General context
        "skytrax_stars", "notable_awards", "recent_upgrades",
    ]

    try:
        # Step 1: fetch Wikipedia article wikitext
        wiki_url = "https://en.wikipedia.org/w/api.php"
        params = {
            "action":  "query",
            "titles":  wiki_slug.replace("_", " "),
            "prop":    "extracts",
            "explaintext": True,
            "exsectionformat": "plain",
            "format":  "json",
        }
        r = requests.get(wiki_url, params=params,
                         headers={"User-Agent": "airline-quality-pipeline/1.0"}, timeout=15)
        r.raise_for_status()
        pages = r.json().get("query", {}).get("pages", {})
        page  = next(iter(pages.values()))
        article_text = page.get("extract", "")

        if not article_text:
            print("no Wikipedia text")
            return {k: None for k in CLAUDE_KEYS}

        # Send the full article — Haiku has a large context window
        # and seat/cabin data can be anywhere in the article
        article_excerpt = article_text

        # Step 2: send to Claude API
        prompt = f"""You are extracting structured airline data from a Wikipedia article.
Airline: {airline_name}

Extract ONLY from the text below. Return ONLY a valid JSON object with exactly these keys.
Use null for any field not mentioned in the text. Do not guess or add information.

Keys to extract:
- eco_legroom_inches: economy legroom/pitch in inches (number only)
- eco_seat_width_inches: economy seat width in inches (number only)  
- eco_screen_size_inches: economy IFE screen size in inches (number only)
- eco_ife_system: name of the IFE system (e.g. "KrisWorld", "ICE")
- eco_power_usb: does economy have USB or power outlet? (true/false)
- eco_recline_inches: economy seat recline in inches (number only)
- biz_flat_bed: does business class have flat bed? (true/false)
- biz_bed_length_inches: business class bed length in inches (number only)
- biz_private_suite: does first/business have private suite? (true/false)
- wifi_provider: wifi provider name (e.g. "Starlink", "Viasat", "Panasonic")
- wifi_all_flights: is wifi available on all flights? (true/false)
- streaming_or_seatback: "streaming", "seatback", or "both"
- cabin_classes_count: number of cabin classes (number only)
- economy_meal_service: is meal service available in economy? (true/false)
- lounge_access: does airline have its own lounges? (true/false)
- route_focus: "long-haul", "short-haul", or "mixed"
- skytrax_stars: Skytrax star rating if mentioned (number only)
- notable_awards: brief description of notable awards (string, max 80 chars)
- recent_upgrades: brief description of recent cabin upgrades (string, max 80 chars)

Wikipedia text:
{article_excerpt}

Return ONLY the JSON object, no explanation, no markdown backticks."""

        # Retry up to 3 times on 529 overloaded errors
        claude_r = None
        for attempt in range(3):
            claude_r = requests.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "Content-Type": "application/json",
                    "x-api-key": CLAUDE_API_KEY,
                    "anthropic-version": "2023-06-01",
                },
                json={
                    "model": "claude-haiku-4-5-20251001",
                    "max_tokens": 1000,
                    "messages": [{"role": "user", "content": prompt}]
                },
                timeout=30
            )
            if claude_r.status_code == 529:
                wait = 10 * (attempt + 1)
                print(f"overloaded, retrying in {wait}s...", end=" ")
                time.sleep(wait)
                continue
            claude_r.raise_for_status()
            break
        else:
            raise Exception("API overloaded after 3 retries")
        response_text = claude_r.json()["content"][0]["text"].strip()

        # Strip markdown code fences if present
        response_text = re.sub(r"^```(?:json)?\n?|\n?```$", "", response_text.strip())

        extracted = json.loads(response_text)

        # Only keep expected keys
        result = {k: extracted.get(k) for k in CLAUDE_KEYS}
        print("OK")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {k: None for k in CLAUDE_KEYS}

# ── 7. FLEET AGE — AVIATIONSTACK ─────────────────────────────────────────────
def fetch_fleet_age(iata_code: str) -> dict:
    """
    Fetch aircraft data from Aviationstack /airplanes endpoint
    and compute average fleet age in years.
    Younger fleet = more modern cabins, better IFE, lower emissions.
    """
    print(f"  [Fleet Age] {iata_code} ...", end=" ")

    if not AVIATIONSTACK_KEY:
        print("SKIPPED (no key)")
        return {"avg_fleet_age_yrs": None, "fleet_count": None}

    try:
        url = "http://api.aviationstack.com/v1/airplanes"
        params = {
            "access_key": AVIATIONSTACK_KEY,
            "airline_iata": iata_code,
            "limit": 100,
        }
        r = None
        for attempt in range(3):
            try:
                r = requests.get(url, params=params, timeout=30 * (attempt + 1))
                r.raise_for_status()
                break
            except requests.exceptions.Timeout:
                if attempt < 2:
                    print(f"timeout, retrying...", end=" ")
                    time.sleep(5)
                else:
                    raise

        data = r.json().get("data", [])
        if not data:
            print("no data")
            return {"avg_fleet_age_yrs": None, "fleet_count": None}

        ages = []
        for plane in data:
            age = plane.get("plane_age")
            if age is not None:
                try:
                    ages.append(float(age))
                except (ValueError, TypeError):
                    continue

        if not ages:
            print("no age data")
            return {"avg_fleet_age_yrs": None, "fleet_count": len(data)}

        result = {
            "avg_fleet_age_yrs": round(sum(ages) / len(ages), 1),
            "fleet_count":       len(data),
        }
        print(f"OK ({len(ages)} aircraft, avg {result['avg_fleet_age_yrs']} yrs)")
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return {"avg_fleet_age_yrs": None, "fleet_count": None}

# ── 8. FLIGHT PRICE — APIFY ───────────────────────────────────────────────────
def fetch_price_for_route(origin: str, destination: str, iata_code: str) -> tuple:
    """
    Fetch price for a single route via Apify.
    Returns (price_usd, price_source, price_stops) or (None, None, None).
    """
    try:
        url = (
            "https://api.apify.com/v2/acts/makework36~flight-price-scraper"
            "/run-sync-get-dataset-items"
        )
        r = requests.post(
            url,
            params={"token": APIFY_TOKEN},
            json={
                "origin":      origin,
                "destination": destination,
                "departDate":  SEARCH_DATE,
                "currency":    "USD",
                "maxFlights":  20,
            },
            timeout=60
        )
        r.raise_for_status()
        results = r.json()
        if not results:
            return None, None, None

        # Prefer this airline's flights, fall back to all
        pool = [
            f for f in results
            if iata_code in str(f.get("airline", "")).upper()
            or iata_code in str(f.get("flightNumber", "")).upper()
        ] or results

        prices = []
        for f in pool:
            price = f.get("bestPrice") or f.get("price")
            if price:
                try:
                    prices.append((float(price), f))
                except (ValueError, TypeError):
                    continue

        if not prices:
            return None, None, None

        prices.sort(key=lambda x: x[0])
        best_price, best_flight = prices[0]
        return (
            round(best_price, 0),
            best_flight.get("cheapestSource") or best_flight.get("source"),
            best_flight.get("stops", 0)
        )
    except Exception:
        return None, None, None

def fetch_price(iata_code: str, top_routes_list: list) -> dict:
    """
    Fetch prices for top 3 routes using Apify Skyscanner scraper.
    Also computes distance and price/km for fair cross-airline comparison.
    """
    print(f"  [Price] {iata_code} ...", end=" ")

    empty = {
        "route1": None, "price1_usd": None, "price1_per_km": None,
        "route2": None, "price2_usd": None, "price2_per_km": None,
        "route3": None, "price3_usd": None, "price3_per_km": None,
        "avg_price_per_km": None,
    }

    if not APIFY_TOKEN:
        print("SKIPPED (no token)")
        return empty

    if not top_routes_list:
        print("no routes to price")
        return empty

    result = {}
    priced = 0
    price_per_km_vals = []

    for i, route_str in enumerate(top_routes_list[:3], start=1):
        try:
            parts = route_str.split("-")
            if len(parts) != 2:
                continue
            origin, destination = parts

            price, source, stops = fetch_price_for_route(origin, destination, iata_code)
            result[f"route{i}"] = route_str

            if price:
                result[f"price{i}_usd"] = price

                # Calculate distance for price/km
                coords_dep = get_airport_coords(origin)
                coords_arr = get_airport_coords(destination)
                if coords_dep and coords_arr:
                    dist_km = haversine_km(*coords_dep, *coords_arr)
                    if dist_km > 0:
                        ppkm = round(price / dist_km, 4)
                        result[f"price{i}_per_km"] = ppkm
                        price_per_km_vals.append(ppkm)

                priced += 1
                print(f"${price}({route_str})", end=" ")
            else:
                result[f"price{i}_usd"] = None
                result[f"price{i}_per_km"] = None

            time.sleep(DELAY)
        except Exception:
            result[f"route{i}"] = route_str
            result[f"price{i}_usd"] = None
            result[f"price{i}_per_km"] = None

    result["avg_price_per_km"] = (
        round(sum(price_per_km_vals) / len(price_per_km_vals), 4)
        if price_per_km_vals else None
    )

    # Fill missing route slots
    for i in range(1, 4):
        for k in [f"route{i}", f"price{i}_usd", f"price{i}_per_km"]:
            result.setdefault(k, None)

    print(f"OK ({priced} routes priced)")
    return result

# ── 9. TOP ROUTES & DESTINATIONS — AVIATIONSTACK ─────────────────────────────
def fetch_routes(iata_code: str) -> dict:
    """
    Fetch airline routes from Aviationstack /routes endpoint.
    Computes top 5 destinations and top 5 routes by frequency.
    Available on Basic plan and above.
    """
    print(f"  [Routes] {iata_code} ...", end=" ")

    empty = {"top_destinations": None, "top_routes": None,
             "total_routes": None, "unique_destinations": None}

    if not AVIATIONSTACK_KEY:
        print("SKIPPED (no key)")
        return empty

    try:
        url = "http://api.aviationstack.com/v1/routes"
        params = {
            "access_key":   AVIATIONSTACK_KEY,
            "airline_iata": iata_code,
            "limit":        100,
        }

        r = None
        for attempt in range(3):
            try:
                r = requests.get(url, params=params, timeout=30 * (attempt + 1))
                r.raise_for_status()
                break
            except requests.exceptions.Timeout:
                if attempt < 2:
                    print(f"timeout, retrying...", end=" ")
                    time.sleep(5)
                else:
                    raise

        data = r.json().get("data", [])
        if not data:
            print("no route data")
            return empty

        # Count destination frequency
        dest_count = {}
        route_list = []

        for route in data:
            dep = route.get("departure", {})
            arr = route.get("arrival", {})

            dep_iata = dep.get("iata", "")
            arr_iata = arr.get("iata", "")
            arr_city = arr.get("airport", arr_iata)

            if arr_iata:
                dest_count[arr_iata] = dest_count.get(arr_iata, 0) + 1
                if dep_iata and arr_iata:
                    route_str = f"{dep_iata}-{arr_iata}"
                    route_list.append(route_str)

        # Top 5 destinations by frequency
        top_dests = sorted(dest_count.items(), key=lambda x: -x[1])[:5]
        top_dest_str = ", ".join(d[0] for d in top_dests)

        # Top 5 unique routes
        seen = set()
        unique_routes = []
        for route_str in route_list:
            if route_str not in seen:
                seen.add(route_str)
                unique_routes.append(route_str)
        top_routes_str = ", ".join(unique_routes[:5])

        # Top 3 routes as structured list for price fetching
        top3_routes = unique_routes[:3]

        result = {
            "top_destinations":    top_dest_str,
            "top_routes":          top_routes_str,
            "total_routes":        len(route_list),
            "unique_destinations": len(dest_count),
            "_top3_routes_list":   top3_routes,   # internal — not saved to CSV
        }
        print(f"OK ({len(route_list)} routes, {len(dest_count)} destinations)")
        time.sleep(DELAY)
        return result

    except Exception as e:
        print(f"ERROR — {e}")
        return empty

# ── 10. COMPOSITE SCORE ───────────────────────────────────────────────────────
def compute_score(row: pd.Series) -> float:
    """
    Simple weighted quality score out of 100.
    Weights: on-time 30%, safety 25%, skytrax 25%, seat comfort 20%
    Adjust weights to your preference.
    """
    score = 0
    weights_used = 0

    # On-time performance (30 pts)
    if pd.notna(row.get("on_time_rate")):
        score += (row["on_time_rate"] / 100) * 30
        weights_used += 30

    # Sentiment score bonus (5 pts) — scale 1-10 → 0-5 pts
    if pd.notna(row.get("sentiment_score")):
        score += (row["sentiment_score"] / 10) * 5
        weights_used += 5

    # Skytrax average across sub-ratings (25 pts) — each sub is 1–5
    skytrax_fields = [
        "skytrax_seat_comfort", "skytrax_cabin_staff", "skytrax_food_beverages",
        "skytrax_ife", "skytrax_ground_service", "skytrax_wifi", "skytrax_value_for_money"
    ]
    skytrax_vals = [row.get(f) for f in skytrax_fields if pd.notna(row.get(f))]
    if skytrax_vals:
        skytrax_avg = sum(skytrax_vals) / len(skytrax_vals)
        score += (skytrax_avg / 5) * 25
        weights_used += 25

    # Seat pitch comfort (20 pts) — 28in=0pts, 36in+=20pts
    if pd.notna(row.get("avg_seat_pitch_inches")):
        pitch_score = min(20, max(0, (row["avg_seat_pitch_inches"] - 28) / 8 * 20))
        score += pitch_score
        weights_used += 20

    # Fleet age — newer is better (10 pts bonus)
    # Under 5 yrs = 10pts, 10 yrs = 5pts, 15+ yrs = 0pts
    if pd.notna(row.get("avg_fleet_age_yrs")):
        age_score = max(0, 10 - (row["avg_fleet_age_yrs"] / 15 * 10))
        score += age_score
        weights_used += 10

    # Price value — cheaper relative to others scores higher
    # We can't score this in isolation so it's handled post-hoc in main()

    # Normalise if not all data is available
    if weights_used > 0 and weights_used < 110:
        score = score / weights_used * 100

    return round(score, 1) if weights_used > 0 else None

# ── MAIN ──────────────────────────────────────────────────────────────────────
def _print_airline_summary(row: dict) -> None:
    """Print a concise result block for one airline immediately after it's fetched."""
    w = 55
    print("\n" + "─" * w)
    print(f"  {row['airline_name']} ({row['iata_code']})  —  score: {row.get('quality_score_100', 'n/a')}")
    print("─" * w)

    def fmt(val, suffix=""):
        return f"{val}{suffix}" if val is not None else "n/a"

    print(f"  On-time: {fmt(row.get('on_time_rate'), '%')}  "
          f"Cancellation: {fmt(row.get('cancellation_rate'), '%')}  "
          f"Avg delay: {fmt(row.get('avg_delay_mins'), ' min')}")
    print(f"  Skytrax stars: {fmt(row.get('skytrax_stars'))}  "
          f"Sentiment: {fmt(row.get('sentiment_score'), '/10')}  "
          f"Recommend: {fmt(row.get('recommend_rate_pct'), '%')}")
    print(f"  Eco pitch: {fmt(row.get('avg_seat_pitch_inches'), 'in')}  "
          f"Biz flat bed: {fmt(row.get('biz_flat_bed'))}  "
          f"Wifi: {fmt(row.get('wifi_provider'))}")
    print(f"  Fleet age: {fmt(row.get('avg_fleet_age_yrs'), ' yrs')}  "
          f"Fleet size: {fmt(row.get('fleet_count'))}  "
          f"Alliance: {fmt(row.get('wiki_alliance'))}")
    print(f"  Safety (10 yr): {fmt(row.get('incidents_last_10yr'), ' incidents')}  "
          f"Fatalities: {fmt(row.get('fatalities_last_10yr'))}")
    if row.get("top_praises"):
        print(f"  Praises:    {row['top_praises']}")
    if row.get("top_complaints"):
        print(f"  Complaints: {row['top_complaints']}")
    prices = [
        f"{row[f'route{i}']} ${row[f'price{i}_usd']}"
        for i in range(1, 4)
        if row.get(f"route{i}") and row.get(f"price{i}_usd")
    ]
    if prices:
        print(f"  Prices: {' | '.join(prices)}")


def main():
    output_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "airline_quality.csv")

    print("=" * 55)
    print("  Airline Quality Data Pipeline")
    print("=" * 55)

    records = []
    first_write = True

    for name, iata, skytrax_slug, fsm_slug, wiki_slug in AIRLINES:
        print(f"\n▶ {name} ({iata})")

        row = {"airline_name": name, "iata_code": iata}

        row.update(fetch_aviationstack(iata))
        row.update(fetch_seat_data(fsm_slug))
        skytrax_data = fetch_skytrax(skytrax_slug)
        review_texts = skytrax_data.pop("_review_texts", []) or []
        row.update(skytrax_data)
        row.update(fetch_sentiment(name, review_texts))
        row.update(fetch_safety(name))
        row.update(fetch_wikipedia(wiki_slug))
        row.update(fetch_wikipedia_claude(wiki_slug, name))
        row.update(fetch_fleet_age(iata))
        routes_data = fetch_routes(iata)
        top_routes_list = routes_data.pop("_top3_routes_list", []) or []
        row.update(routes_data)
        row.update(fetch_price(iata, top_routes_list))

        # Compute score immediately (price-value bonus added in final pass below)
        row["quality_score_100"] = compute_score(row)

        # Print a summary for this airline right away
        _print_airline_summary(row)

        # Append row to CSV so results are saved progressively
        pd.DataFrame([row]).to_csv(
            output_path, mode="a", header=first_write, index=False
        )
        first_write = False
        print(f"  💾 Appended to {output_path}")

        records.append(row)

    # ── Final pass: apply price-value normalisation and re-save sorted ──────────
    print("\n" + "=" * 55)
    print("  Final pass: price normalisation & ranking")
    print("=" * 55)

    df = pd.DataFrame(records)
    df["quality_score_100"] = df.apply(compute_score, axis=1)

    # Price value score — normalise avg_price_per_km across airlines (lower = better)
    # Adds up to 10 bonus points for being cheapest per km
    if "avg_price_per_km" in df.columns and df["avg_price_per_km"].notna().any():
        min_ppkm = df["avg_price_per_km"].min()
        max_ppkm = df["avg_price_per_km"].max()
        ppkm_range = max_ppkm - min_ppkm
        if ppkm_range > 0:
            df["price_value_score"] = (
                (max_ppkm - df["avg_price_per_km"]) / ppkm_range * 10
            ).round(1)
            df["quality_score_100"] = (
                df["quality_score_100"] + df["price_value_score"].fillna(0)
            ).round(1)

    df = df.sort_values("quality_score_100", ascending=False).reset_index(drop=True)
    df.index += 1   # rank starts at 1
    df.to_csv(output_path, index_label="rank")

    print("\nFinal rankings:")
    for rank, row in df.iterrows():
        print(f"  {rank}. {row['airline_name']:25s}  {row['quality_score_100']}")
    print(f"\n✅ Saved to {output_path}")

if __name__ == "__main__":
    main()

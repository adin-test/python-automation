"""
Destination Rank Metric Pipeline
=================================
Scores destinations (city, country, or city/country) across 5 pillars:

  1. Traveller Sentiment    — 25%  (TripAdvisor via Apify — batched, shared run)
  2. Affordability          — 25%  (Numbeo via Apify — batched)
  3. Tourism Infrastructure — 15%  (TripAdvisor via Apify — batched, shared run)
  4. Digital Nomad          — 20%  (Numbeo internet + Geoapify coworking count, per destination)
  5. Social & Cultural Buzz — 15%  (Time Out + Condé Nast scraped once + Ahrefs search volume)

Actors used (1 total):
  1. maxcopell/tripadvisor  — Sentiment + Infrastructure (1 batched attractions run)

Numbeo is scraped directly (no Apify): rankings page first, Teleport API fallback.

DIGITAL NOMAD PILLAR REBUILT (NomadList actor removed):
  The community NomadList Apify actor had no documented output schema and
  repeatedly returned unmappable/empty fields across multiple attempts.
  It's been replaced with sources already proven working in this pipeline:
    - nomad_wifi_speed_mbps: best-effort from the Numbeo batch (nb.internet_speed_mbps)
    - nomad_coworking_count: Geoapify Places, category 'office.coworking',
      within GEOAPIFY_RADIUS_M of the destination's coordinates (same
      Geoapify integration used for wv_see/do/eat)
    - visa_ease_bonus: static visa-on-arrival lookup (+10), unchanged
  See HANDOVER.md for details and tradeoffs of this decision.

BUZZ PILLAR REBUILT (Instagram/TikTok actors removed):
  Like NomadList, these were community actors never validated with real
  output during development. The "social volume" half of buzz_score (50%)
  now uses Ahrefs' seo_search_volume for "{city} travel" — already fetched
  once per destination for the travel-guide SEO fields, now shared with
  score_buzz() to avoid a second Ahrefs call. If AHREFS_API_KEY isn't
  configured, this falls back to the same 20.0 "unranked" constant used
  for missing Time Out / Condé Nast rankings. The editorial half (50%,
  Time Out + Condé Nast) is unchanged.

COST NOTE: Batching destinations into a single actor run avoids paying the
per-run compute-unit (CU) startup/initialization overhead N times. The
pay-per-result (PPE) cost stays the same either way, but CU overhead is cut
roughly Nx. Time Out / Condé Nast editorial rankings are also scraped ONCE
total and reused for every destination (not Apify, but same principle).

⚠️ VERIFY BEFORE SCALING: batch input field names were confirmed against
actor error messages (TripAdvisor uses `startUrls`, not `query`/array).
If actor schemas change again, run a small test batch (2-3 destinations)
and check the Apify Console output before running against your full
destination list.

TRAVEL GUIDE METADATA (display-only, --skip guide to disable):
  - Climate, currency, visa, budget, airport (see earlier sections)
  - Wikivoyage: canonical destination NAME + short description + URL
    (free, no key — answers "CSV has numbers but no names"), PLUS
    wv_see/wv_do/wv_eat — lists of attraction/activity/restaurant names
    parsed from Wikivoyage's See/Do/Eat sections. If any of these come
    back empty, Geoapify Places (GEOAPIFY_API_KEY, free tier) fills the
    gap using the destination's coordinates + category.
  - SEO keyword data: Ahrefs API v3 Keywords Explorer — search volume,
    keyword difficulty, CPC for "{city} travel" + top related query by
    volume among 3 candidate keywords (requires AHREFS_API_KEY, paid
    Ahrefs plan with API access — min 50 units/request). NOTE: this is
    now ALSO used by the buzz pillar (see above) — fetched once and shared.

Usage:
    python destination_pipeline.py
    python destination_pipeline.py --destinations "Bali Indonesia"
    python destination_pipeline.py --skip nomad buzz
    python destination_pipeline.py --resume
    python destination_pipeline.py --csv my_destinations.csv
"""

import argparse
import json
import os
import re
import time
import random
import logging
import sys
from datetime import datetime, timezone
from typing import Optional

import requests
import pandas as pd
import numpy as np
from bs4 import BeautifulSoup
from dotenv import load_dotenv
import anthropic

load_dotenv()

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────

WEIGHTS = {
    "sentiment":      0.25,
    "affordability":  0.25,
    "infrastructure": 0.15,
    "nomad":          0.20,
    "buzz":           0.15,
}

# Actors — consolidated to 2, each called ONCE per pipeline run (batched).
# NomadList actor removed (see "Digital nomad pillar rebuilt" below).
# Instagram/TikTok actors removed — see "Buzz pillar rebuilt" in HANDOVER.md:
# they were never validated with real output (same undocumented-schema risk
# as the removed NomadList actor), unlike TripAdvisor and Numbeo which we've
# both seen return real data during development.
ACTORS = {
    "tripadvisor": "maxcopell/tripadvisor",
}

APIFY_TOKEN = os.environ.get("APIFY_TOKEN", "")
APIFY_BASE  = "https://api.apify.com/v2"

# Travel guide metadata APIs (free, non-Apify — run per destination)
AVIATIONSTACK_API_KEY = os.environ.get("AVIATIONSTACK_API_KEY", "")
AERODATABOX_API_KEY   = os.environ.get("AERODATABOX_API_KEY", "")  # RapidAPI key — substitute for AviationStack
AERODATABOX_HOST      = "aerodatabox.p.rapidapi.com"

OPEN_METEO_GEOCODE  = "https://geocoding-api.open-meteo.com/v1/search"
OPEN_METEO_ARCHIVE  = "https://archive-api.open-meteo.com/v1/archive"
RESTCOUNTRIES_BASE  = "https://restcountries.com/v3.1/name"
FRANKFURTER_BASE    = "https://api.frankfurter.app/latest"

# SEO keyword data — Ahrefs API v3 (paid plans only, min 50 units/request)
AHREFS_API_KEY  = os.environ.get("AHREFS_API_KEY", "")
AHREFS_BASE     = "https://api.ahrefs.com/v3"

# Claude AI — narrative guide fields (getting_around, local_cuisine, tipping_culture, safety_tips)
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")

# Geoapify Places — fallback for Wikivoyage See/Do/Eat when those sections are empty
GEOAPIFY_API_KEY = os.environ.get("GEOAPIFY_API_KEY", "")
GEOAPIFY_PLACES  = "https://api.geoapify.com/v2/places"

# Geoapify Places categories per Wikivoyage section, plus a category for
# the digital-nomad coworking-space count (replaces the old NomadList actor)
# https://apidocs.geoapify.com/docs/places/#categories
GEOAPIFY_CATEGORIES = {
    "see": "tourism.sights,entertainment.museum,building.historic",
    "do":  "entertainment,leisure.park,sport",
    "eat": "catering.restaurant,catering.cafe",
    "coworking": "office.coworking",
}
GEOAPIFY_RADIUS_M = 8000  # search radius around the destination's coordinates

POWER_PLUG_TYPES = {
    # Asia & Pacific
    "japan": "Type A/B (100V)",
    "thailand": "Type A/B/C (220V)",
    "indonesia": "Type C/F (230V)",
    "malaysia": "Type G (240V)",
    "singapore": "Type G (230V)",
    "vietnam": "Type A/C/D (220V)",
    "philippines": "Type A/B/C (220V)",
    "cambodia": "Type A/C/G (230V)",
    "myanmar": "Type C/D/F/G (230V)",
    "laos": "Type A/B/C (230V)",
    "china": "Type A/C/I (220V)",
    "hong kong": "Type G (220V)",
    "south korea": "Type C/F (220V)",
    "taiwan": "Type A/B (110V)",
    "india": "Type C/D/M (230V)",
    "sri lanka": "Type D/G/M (230V)",
    "maldives": "Type D/G/J/K/L (230V)",
    "nepal": "Type C/D/M (230V)",
    "bangladesh": "Type C/D/G/K (220V)",
    "australia": "Type I (230V)",
    "new zealand": "Type I (230V)",
    "fiji": "Type I (240V)",
    # Middle East & Central Asia
    "uae": "Type G (220V)",
    "united arab emirates": "Type G (220V)",
    "saudi arabia": "Type A/B/G (127V/220V)",
    "qatar": "Type D/G (240V)",
    "jordan": "Type B/C/D/F/G/J (230V)",
    "turkey": "Type C/F (230V)",
    "israel": "Type C/H/M (230V)",
    "georgia": "Type C/F (220V)",
    # Europe
    "france": "Type C/E (230V)",
    "germany": "Type C/F (230V)",
    "italy": "Type C/F/L (230V)",
    "spain": "Type C/F (230V)",
    "portugal": "Type C/F (230V)",
    "greece": "Type C/F (230V)",
    "uk": "Type G (230V)",
    "united kingdom": "Type G (230V)",
    "ireland": "Type G (230V)",
    "netherlands": "Type C/F (230V)",
    "belgium": "Type C/E (230V)",
    "switzerland": "Type C/J (230V)",
    "austria": "Type C/F (230V)",
    "czech republic": "Type C/E (230V)",
    "hungary": "Type C/F (230V)",
    "poland": "Type C/E/F (230V)",
    "croatia": "Type C/F (230V)",
    "sweden": "Type C/F (230V)",
    "norway": "Type C/F (230V)",
    "denmark": "Type C/E/F/K (230V)",
    "finland": "Type C/F (230V)",
    "russia": "Type C/F (220V)",
    "albania": "Type C/F (230V)",
    "serbia": "Type C/F (230V)",
    "north macedonia": "Type C/F (230V)",
    # Americas
    "usa": "Type A/B (120V)",
    "united states": "Type A/B (120V)",
    "canada": "Type A/B (120V)",
    "mexico": "Type A/B (127V)",
    "brazil": "Type C/N (127V/220V)",
    "argentina": "Type C/I (220V)",
    "peru": "Type A/B/C (220V)",
    "colombia": "Type A/B (110V)",
    "chile": "Type C/L (220V)",
    "costa rica": "Type A/B (120V)",
    "cuba": "Type A/B/C/L (110V/220V)",
    # Africa
    "kenya": "Type G (240V)",
    "ethiopia": "Type C/E/F/L (220V)",
    "tanzania": "Type D/G (230V)",
    "morocco": "Type C/E (220V)",
    "egypt": "Type C/F (220V)",
    "south africa": "Type C/D/M/N (230V)",
    "nigeria": "Type D/G (230V)",
}

# Delay (seconds) between batched actor calls — set from --delay in main()
INTER_CALL_DELAY = 2.0

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────

def safe_get(url: str, retries: int = 3) -> Optional[requests.Response]:
    for attempt in range(retries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=20)
            if r.status_code == 200:
                return r
            log.warning(f"HTTP {r.status_code} for {url}")
        except requests.RequestException as e:
            log.warning(f"Request error ({attempt+1}/{retries}): {e}")
        time.sleep(random.uniform(2, 5))
    return None


def apify_run(actor_key: str, input_data: dict, timeout: int = 300) -> Optional[list]:
    """
    Run an Apify actor asynchronously to avoid the 300s sync endpoint limit.

    Flow:
      1. POST /runs       → starts the run, returns runId + datasetId immediately
      2. Poll /runs/{id}  → wait until status is SUCCEEDED or FAILED
      3. GET /datasets/{datasetId}/items → fetch all results
    """
    if not APIFY_TOKEN:
        log.warning("No APIFY_TOKEN found in .env — skipping Apify call")
        return None

    actor_id   = ACTORS[actor_key]
    actor_slug = actor_id.replace("/", "~")

    # ── Step 1: start the run ──
    try:
        start_r = requests.post(
            f"{APIFY_BASE}/acts/{actor_slug}/runs",
            json=input_data,
            params={"token": APIFY_TOKEN},
            timeout=60,
        )
        if start_r.status_code not in (200, 201):
            log.warning(f"Apify [{actor_id}] start failed {start_r.status_code}: {start_r.text[:200]}")
            return None
        run_data   = start_r.json().get("data", {})
        run_id     = run_data.get("id")
        dataset_id = run_data.get("defaultDatasetId")
        if not run_id:
            log.warning(f"Apify [{actor_id}] no runId in response: {start_r.text[:200]}")
            return None
        log.info(f"Apify [{actor_id}] run started: {run_id}")
    except Exception as e:
        log.warning(f"Apify [{actor_id}] start error: {e}")
        return None

    # ── Step 2: poll until done ──
    deadline    = time.time() + max(timeout, 600)
    poll_delay  = 10
    final_status = None
    while time.time() < deadline:
        try:
            poll_r = requests.get(
                f"{APIFY_BASE}/acts/{actor_slug}/runs/{run_id}",
                params={"token": APIFY_TOKEN},
                timeout=30,
            )
            if poll_r.status_code == 200:
                status = poll_r.json().get("data", {}).get("status", "")
                log.info(f"Apify [{actor_id}] run {run_id}: {status}")
                if status == "SUCCEEDED":
                    final_status = status
                    dataset_id   = poll_r.json()["data"].get("defaultDatasetId", dataset_id)
                    break
                if status in ("FAILED", "ABORTED", "TIMED-OUT"):
                    log.warning(f"Apify [{actor_id}] run {run_id} ended with status: {status}")
                    return None
        except Exception as e:
            log.warning(f"Apify [{actor_id}] poll error: {e}")
        time.sleep(poll_delay)
        poll_delay = min(poll_delay * 1.5, 60)  # back off up to 60s between polls

    if final_status != "SUCCEEDED":
        log.warning(f"Apify [{actor_id}] run {run_id} did not complete within {timeout}s")
        return None

    # ── Step 3: fetch dataset items ──
    try:
        items_r = requests.get(
            f"{APIFY_BASE}/datasets/{dataset_id}/items",
            params={"token": APIFY_TOKEN, "format": "json", "clean": "true"},
            timeout=120,
        )
        if items_r.status_code == 200:
            items = items_r.json()
            log.info(f"Apify [{actor_id}] fetched {len(items)} items")
            return items
        log.warning(f"Apify [{actor_id}] dataset fetch {items_r.status_code}: {items_r.text[:200]}")
    except Exception as e:
        log.warning(f"Apify [{actor_id}] dataset fetch error: {e}")
    return None


def normalise(value: float, min_val: float, max_val: float, invert: bool = False) -> float:
    """Normalise a value to 0–100."""
    if max_val == min_val:
        return 50.0
    score = (value - min_val) / (max_val - min_val) * 100
    score = max(0.0, min(100.0, score))
    return round(100 - score if invert else score, 2)


def log_scale(value: float, cap: float = 10_000_000) -> float:
    """Log-scale a large count (e.g. social media mentions)."""
    if value <= 0:
        return 0.0
    return np.log1p(min(value, cap)) / np.log1p(cap) * 100


def _first_present(d: dict, *keys: str):
    """
    Return the first non-None value found at any of the given keys.
    Supports simple dot-paths for nested dicts, e.g. "internet.speed".
    Used for defensive lookups against actor output whose exact field
    names haven't been confirmed live.
    """
    for key in keys:
        val = d
        for part in key.split("."):
            if isinstance(val, dict) and part in val:
                val = val[part]
            else:
                val = None
                break
        if val is not None:
            return val
    return None


def match_item(items: list, *keywords: str) -> Optional[dict]:
    """Return the first item whose JSON representation contains ALL keywords
    (case-insensitive). Used to map batched actor results back to a
    specific destination."""
    if not items:
        return None
    kws = [k.lower() for k in keywords if k]
    for item in items:
        try:
            blob = json.dumps(item).lower()
        except (TypeError, ValueError):
            continue
        if all(k in blob for k in kws):
            return item
    return None


def match_items(items: list, *keywords: str) -> list:
    """Return ALL items whose JSON representation contains ALL keywords
    (case-insensitive)."""
    if not items:
        return []
    kws = [k.lower() for k in keywords if k]
    matched = []
    for item in items:
        try:
            blob = json.dumps(item).lower()
        except (TypeError, ValueError):
            continue
        if all(k in blob for k in kws):
            matched.append(item)
    return matched


# ─────────────────────────────────────────────
# BATCHED FETCHES — ONE ACTOR CALL FOR ALL DESTINATIONS
# ─────────────────────────────────────────────

def fetch_tripadvisor_batch(destinations: list) -> dict:
    """
    ONE batched TripAdvisor run (attractions only) covering ALL destinations.

    Sentiment uses attraction-level data (avg rating + total review volume)
    instead of a separate geo run — same signal quality, half the Apify cost.

    Infrastructure uses the same run: attraction count + avg rating.
    """
    log.info(f"[TripAdvisor] Batched attractions run for {len(destinations)} destination(s)")
    result = {
        d["idx"]: {
            "geo_rating": None, "geo_reviews": None,
            "attraction_count": None, "attraction_avg_rating": None,
        }
        for d in destinations
    }

    # Use query field: actor resolves the city name to the first matching
    # TripAdvisor location and scrapes its attractions listing page.
    # NOTE: query only accepts a single string — batching across cities is not
    # supported this way. For now we test with one city; multi-city batching
    # needs a different strategy (see fetch_tripadvisor_batch TODO).
    query = f"{destinations[0]['city']}, {destinations[0]['country']}" if len(destinations) == 1 else f"{destinations[0]['city']}"
    attr_items = apify_run(
        "tripadvisor",
        {
            "query": query,
            "includeAttractions": True,
            "includeHotels": False,
            "includeRestaurants": False,
            "maxItemsPerQuery": 50,
            "language": "en",
        },
        timeout=max(300, 90 * len(destinations)),
    ) or []

    for d in destinations:
        matches = match_items(attr_items, d["city"], d["country"])
        if matches:
            ratings     = [m.get("rating") for m in matches if m.get("rating")]
            avg_rating  = round(sum(ratings) / len(ratings), 2) if ratings else None
            total_reviews = sum(m.get("numberOfReviews") or 0 for m in matches)

            result[d["idx"]]["attraction_count"]      = len(matches)
            result[d["idx"]]["attraction_avg_rating"]  = avg_rating
            # Reuse geo_rating / geo_reviews slots for sentiment —
            # now derived from attractions instead of a separate geo run
            result[d["idx"]]["geo_rating"]  = avg_rating
            result[d["idx"]]["geo_reviews"] = total_reviews or None

    return result


def _fetch_numbeo_rankings() -> dict:
    """
    Scrape Numbeo's city rankings page ONCE — returns a dict keyed by
    lowercase city name → {col_index, restaurant_index, local_purchasing}.
    One request covers all destinations; avoids per-city JS-rendering issues.
    """
    url = "https://www.numbeo.com/cost-of-living/rankings.jsp"
    log.info(f"[Numbeo] Fetching rankings page: {url}")
    r = safe_get(url)
    if not r:
        log.warning("[Numbeo] Could not load rankings page")
        return {}

    soup    = BeautifulSoup(r.text, "html.parser")
    # Find the main data table — try id="t2" first, then any table with the right headers
    table = soup.find("table", {"id": "t2"})
    if not table:
        for t in soup.find_all("table"):
            if "Cost of Living Index" in t.get_text():
                table = t
                break
    if not table:
        log.warning("[Numbeo] Rankings page: no data table found — page may be JS-rendered")
        return {}

    # Map column headers to field names
    headers   = [th.get_text(strip=True).lower() for th in table.find_all("th")]
    col_index_col = next((i for i, h in enumerate(headers) if h == "cost of living index"), None)
    rest_col      = next((i for i, h in enumerate(headers) if "restaurant price" in h), None)
    purch_col     = next((i for i, h in enumerate(headers) if "local purchasing" in h), None)
    city_col      = next((i for i, h in enumerate(headers) if "city" in h), None)

    if city_col is None or col_index_col is None:
        log.warning(f"[Numbeo] Rankings page: unexpected headers: {headers}")
        return {}

    rankings = {}
    for row in table.find_all("tr"):
        tds = row.find_all("td")
        if not tds or len(tds) <= max(filter(None, [col_index_col, rest_col, purch_col, city_col])):
            continue
        # City name — strip country suffix (e.g. "Hong Kong, China" → "hong kong")
        raw_city  = tds[city_col].get_text(strip=True)
        city_key  = raw_city.split(",")[0].strip().lower()
        if not city_key:
            continue
        entry = {}
        for field, idx in [("col_index", col_index_col), ("restaurant_index", rest_col), ("local_purchasing", purch_col)]:
            if idx is not None and idx < len(tds):
                try:
                    entry[field] = float(tds[idx].get_text(strip=True))
                except ValueError:
                    pass
        if entry:
            rankings[city_key] = entry

    log.info(f"[Numbeo] Rankings loaded: {len(rankings)} cities")
    return rankings


def _fetch_teleport_cost(city: str) -> dict:
    """
    Teleport API fallback — returns approximate col_index for cities not in
    Numbeo's rankings page. Teleport 'Cost of Living' score (0–10, higher=cheaper)
    is converted to Numbeo's col_index scale (20–120, higher=more expensive).
    Uses verify=False to work around Windows SSL handshake issues with api.teleport.org.
    """
    if not city or city.lower() == "nan":
        return {}
    slug = city.lower().replace(" ", "-")
    url  = f"https://api.teleport.org/api/urban_areas/slug:{slug}/scores/"
    try:
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        r = requests.get(url, headers=HEADERS, timeout=20, verify=False)
        if r.status_code != 200:
            log.warning(f"[Teleport] {city}: HTTP {r.status_code}")
            return {}
        for cat in r.json().get("categories", []):
            if "cost of living" in cat.get("name", "").lower():
                score     = cat.get("score_out_of_10", 5)
                col_index = round(120 - (score * 10), 1)
                log.info(f"[Teleport] {city}: cost score {score}/10 → col_index ~{col_index}")
                return {"col_index": col_index}
    except Exception as e:
        log.warning(f"[Teleport] {city}: {e}")
    return {}


def fetch_numbeo_batch(destinations: list) -> dict:
    """
    1. Scrape Numbeo rankings page once → covers most cities in one request.
    2. Teleport API fallback for any city not found in rankings.
    3. Accept None if both fail (scoring renormalises around missing pillars).
    """
    result = {
        d["idx"]: {
            "col_index": None, "restaurant_index": None,
            "local_purchasing": None, "internet_speed_mbps": None,
        }
        for d in destinations
    }

    rankings = _fetch_numbeo_rankings()
    if not rankings:
        log.warning(
            "[Numbeo] Rankings page returned 0 cities — likely JS-rendered. "
            "All destinations will fall through to Teleport API fallback."
        )

    for d in destinations:
        city_key = d["city"].lower()
        if city_key in rankings:
            result[d["idx"]].update(rankings[city_key])
            log.info(f"[Numbeo] {d['city']}: {rankings[city_key]}")

    # Filter out nan/blank cities before hitting Teleport
    missing = [
        d for d in destinations
        if result[d["idx"]]["col_index"] is None
        and d["city"] and d["city"].lower() != "nan"
    ]
    if missing:
        log.info(f"[Numbeo] {len(missing)} city/cities not in rankings — trying Teleport API")
        for d in missing:
            data = _fetch_teleport_cost(d["city"])
            if data:
                result[d["idx"]].update(data)
            else:
                log.warning(f"[Numbeo] {d['city']}: no affordability data from any source — will score without it")
            time.sleep(random.uniform(0.5, 1))

    return result


def fetch_editorial_rankings() -> dict:
    """
    Scrape Time Out + Condé Nast 'best cities' lists ONCE total
    (not per destination) and return the raw heading text in order,
    so each destination's rank can be looked up by substring match.
    """
    log.info("[Buzz] Fetching editorial rankings (Time Out + Condé Nast) — once")
    rankings = {"timeout": [], "cntraveller": []}

    r = safe_get("https://www.timeout.com/things-to-do/best-cities-in-the-world")
    if r:
        soup = BeautifulSoup(r.text, "html.parser")
        rankings["timeout"] = [
            tag.get_text(strip=True) for tag in soup.find_all(["h2", "h3", "li"])
        ]

    r = safe_get("https://www.cntraveller.com/gallery/best-cities-in-the-world")
    if r:
        soup = BeautifulSoup(r.text, "html.parser")
        rankings["cntraveller"] = [
            tag.get_text(strip=True) for tag in soup.find_all(["h2", "h3", "li", "figcaption"])
        ]

    return rankings


def get_editorial_rank(city: str, rankings: dict, key: str) -> Optional[int]:
    for i, text in enumerate(rankings.get(key, [])):
        if city.lower() in text.lower():
            return i + 1
    return None


# ─────────────────────────────────────────────
# PILLAR 1 — TRAVELLER SENTIMENT (25%)
# ─────────────────────────────────────────────

def score_sentiment(ta: dict) -> dict:
    result = {
        "tripadvisor_rating":  ta.get("geo_rating"),
        "tripadvisor_reviews": ta.get("geo_reviews"),
        "sentiment_score":     None,
    }
    scores = []
    if ta.get("geo_rating"):
        scores.append(normalise(ta["geo_rating"], 1, 5))
    if ta.get("geo_reviews"):
        scores.append(min(log_scale(ta["geo_reviews"], 500_000), 100))
    result["sentiment_score"] = round(sum(scores) / len(scores), 2) if scores else None
    return result


# ─────────────────────────────────────────────
# PILLAR 2 — AFFORDABILITY (25%)
# ─────────────────────────────────────────────

def score_affordability(nb: dict) -> dict:
    result = {
        "numbeo_col_index":        nb.get("col_index"),
        "numbeo_restaurant_index": nb.get("restaurant_index"),
        "numbeo_local_purchasing": nb.get("local_purchasing"),
        "affordability_score":     None,
    }
    scores = []
    if nb.get("col_index"):
        scores.append(normalise(nb["col_index"], 20, 120, invert=True))
    if nb.get("restaurant_index"):
        scores.append(normalise(nb["restaurant_index"], 10, 120, invert=True))
    result["affordability_score"] = round(sum(scores) / len(scores), 2) if scores else None
    return result


# ─────────────────────────────────────────────
# PILLAR 3 — TOURISM INFRASTRUCTURE (15%)
# ─────────────────────────────────────────────

def score_infrastructure(ta: dict) -> dict:
    result = {
        "tripadvisor_attraction_count":      ta.get("attraction_count"),
        "tripadvisor_attraction_avg_rating": ta.get("attraction_avg_rating"),
        "infrastructure_score":              None,
    }
    scores = []
    if ta.get("attraction_count"):
        scores.append(min(log_scale(ta["attraction_count"], 500), 100))
    if ta.get("attraction_avg_rating"):
        scores.append(normalise(ta["attraction_avg_rating"], 1, 5))
    result["infrastructure_score"] = round(sum(scores) / len(scores), 2) if scores else None
    return result


# ─────────────────────────────────────────────
# PILLAR 4 — DIGITAL NOMAD FRIENDLINESS (20%)
# ─────────────────────────────────────────────

VISA_ON_ARRIVAL = {
    "thailand", "indonesia", "malaysia", "vietnam", "philippines",
    "cambodia", "maldives", "sri lanka", "jordan", "georgia",
    "kenya", "ethiopia", "tanzania", "albania", "north macedonia",
    "serbia", "turkey", "mexico", "colombia", "peru", "brazil",
}

def score_nomad(city: str, country: str, nb: dict, coworking_count: Optional[int]) -> dict:
    """
    Digital nomad friendliness, built from sources already proven to work
    in this pipeline (NomadList actor removed — see HANDOVER.md):
      - nomad_wifi_speed_mbps: best-effort from the Numbeo batch (nb).
        Numbeo's cost-of-living scraper doesn't always include an internet
        field; if absent this stays None and is simply excluded below.
      - nomad_coworking_count: Geoapify Places, category 'office.coworking',
        within GEOAPIFY_RADIUS_M of the destination's coordinates.
      - visa_ease_bonus: static visa-on-arrival lookup (+10).
    """
    result = {
        "nomad_wifi_speed_mbps":    (nb or {}).get("internet_speed_mbps"),
        "nomad_coworking_count":    coworking_count,
        "visa_ease_bonus":          0,
        "nomad_friendliness_score": None,
    }

    if country.lower() in VISA_ON_ARRIVAL:
        result["visa_ease_bonus"] = 10

    scores = []
    if result["nomad_wifi_speed_mbps"]:
        scores.append(normalise(result["nomad_wifi_speed_mbps"], 0, 200))
    if result["nomad_coworking_count"]:
        scores.append(min(log_scale(result["nomad_coworking_count"], 50), 100))

    base = round(sum(scores) / len(scores), 2) if scores else None
    if base is not None:
        result["nomad_friendliness_score"] = min(100, round(base + result["visa_ease_bonus"], 2))
    elif result["visa_ease_bonus"]:
        # No wifi/coworking signal at all — visa bonus alone isn't a
        # meaningful 0-100 score, so leave nomad_friendliness_score as
        # None rather than reporting a misleadingly low/odd number.
        log.warning(f"[Nomad] {city}: no wifi or coworking data — nomad_friendliness_score left blank")

    return result


# ─────────────────────────────────────────────
# PILLAR 5 — SOCIAL & CULTURAL BUZZ (15%)
# ─────────────────────────────────────────────

def score_buzz(city: str, country: str, rankings: dict, seo: dict) -> dict:
    """
    Social & cultural buzz, 50% editorial + 50% "social volume" proxy.

    BUZZ PILLAR REBUILT (Instagram/TikTok actors removed):
    Those actors were never validated with real output during development
    (same undocumented-schema risk as the removed NomadList actor). The
    "social volume" half of this score now uses Ahrefs' search-volume for
    "{city} travel" (seo_search_volume, already fetched once per destination
    for the travel-guide SEO fields — see fetch_seo_keyword_data). If
    AHREFS_API_KEY isn't configured, this falls back to the same 20.0
    "unranked" constant used for missing editorial rankings.
    """
    result = {
        "timeout_rank":     get_editorial_rank(city, rankings, "timeout"),
        "cntraveller_rank": get_editorial_rank(city, rankings, "cntraveller"),
        "buzz_score":       None,
    }

    # ── Editorial half ──
    editorial_scores = []
    for rank_val in [result["timeout_rank"], result["cntraveller_rank"]]:
        editorial_scores.append(
            normalise(rank_val, 1, 100, invert=True) if rank_val else 20.0
        )
    editorial = round(sum(editorial_scores) / len(editorial_scores), 2)

    # ── Social-volume half (Ahrefs search volume proxy) ──
    search_volume = (seo or {}).get("seo_search_volume")
    social_score = log_scale(search_volume, cap=100_000) if search_volume else 20.0

    result["buzz_score"] = round(editorial * 0.5 + social_score * 0.5, 2)
    return result


# ─────────────────────────────────────────────
# TRAVEL GUIDE METADATA (display-only, not scored)
# Free, non-Apify APIs — run per destination (no actor-batching benefit)
# ─────────────────────────────────────────────

def geocode_city(city: str, country: str) -> Optional[tuple]:
    """Get (lat, lon) for a city via Open-Meteo geocoding (free, no key)."""
    r = safe_get(f"{OPEN_METEO_GEOCODE}?name={requests.utils.quote(city)}&count=1")
    if not r:
        return None
    results = r.json().get("results")
    if not results:
        return None
    return results[0]["latitude"], results[0]["longitude"]


MONTH_NAMES = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]


def fetch_climate(city: str, country: str) -> dict:
    """
    Avg annual temp, total rainfall, and best months to visit —
    via Open-Meteo geocoding + historical archive (free, no key).
    """
    log.info(f"[Climate] {city}, {country}")
    result = {
        "avg_temp_c": None,
        "total_rainfall_mm": None,
        "best_months_to_visit": None,
    }

    coords = geocode_city(city, country)
    if not coords:
        log.warning(f"[Climate] Could not geocode {city}, {country}")
        return result
    lat, lon = coords

    # Last full year of data, archive API has ~5 day delay
    end = datetime.now(timezone.utc).date() - pd.Timedelta(days=7)
    start = end - pd.Timedelta(days=365)

    url = (
        f"{OPEN_METEO_ARCHIVE}?latitude={lat}&longitude={lon}"
        f"&start_date={start}&end_date={end}"
        f"&daily=temperature_2m_mean,precipitation_sum&timezone=auto"
    )
    r = safe_get(url)
    if not r:
        return result

    daily = r.json().get("daily", {})
    if not daily.get("time"):
        return result

    df = pd.DataFrame({
        "date": pd.to_datetime(daily["time"]),
        "temp": daily.get("temperature_2m_mean"),
        "rain": daily.get("precipitation_sum"),
    }).dropna()

    if df.empty:
        return result

    result["avg_temp_c"] = round(df["temp"].mean(), 1)
    result["total_rainfall_mm"] = round(df["rain"].sum(), 0)

    # Best months: comfortable temp (18-28°C) and below-median rainfall
    df["month"] = df["date"].dt.month
    monthly = df.groupby("month").agg(temp=("temp", "mean"), rain=("rain", "sum"))
    rain_median = monthly["rain"].median()
    best = monthly[
        (monthly["temp"] >= 18) & (monthly["temp"] <= 28) & (monthly["rain"] <= rain_median)
    ].index.tolist()
    if best:
        result["best_months_to_visit"] = ", ".join(MONTH_NAMES[m - 1] for m in sorted(best))

    return result


COUNTRY_INFO_STATIC = {
    # Asia & Pacific
    "japan":                {"currency": "JPY", "language": "Japanese"},
    "thailand":             {"currency": "THB", "language": "Thai"},
    "indonesia":            {"currency": "IDR", "language": "Indonesian"},
    "malaysia":             {"currency": "MYR", "language": "Malay"},
    "singapore":            {"currency": "SGD", "language": "English"},
    "vietnam":              {"currency": "VND", "language": "Vietnamese"},
    "philippines":          {"currency": "PHP", "language": "Filipino"},
    "cambodia":             {"currency": "KHR", "language": "Khmer"},
    "myanmar":              {"currency": "MMK", "language": "Burmese"},
    "laos":                 {"currency": "LAK", "language": "Lao"},
    "china":                {"currency": "CNY", "language": "Mandarin Chinese"},
    "hong kong":            {"currency": "HKD", "language": "Cantonese"},
    "south korea":          {"currency": "KRW", "language": "Korean"},
    "taiwan":               {"currency": "TWD", "language": "Mandarin Chinese"},
    "india":                {"currency": "INR", "language": "Hindi"},
    "sri lanka":            {"currency": "LKR", "language": "Sinhala"},
    "maldives":             {"currency": "MVR", "language": "Dhivehi"},
    "nepal":                {"currency": "NPR", "language": "Nepali"},
    "bangladesh":           {"currency": "BDT", "language": "Bengali"},
    "pakistan":             {"currency": "PKR", "language": "Urdu"},
    "australia":            {"currency": "AUD", "language": "English"},
    "new zealand":          {"currency": "NZD", "language": "English"},
    "fiji":                 {"currency": "FJD", "language": "English"},
    # Middle East & Central Asia
    "uae":                  {"currency": "AED", "language": "Arabic"},
    "united arab emirates": {"currency": "AED", "language": "Arabic"},
    "saudi arabia":         {"currency": "SAR", "language": "Arabic"},
    "qatar":                {"currency": "QAR", "language": "Arabic"},
    "jordan":               {"currency": "JOD", "language": "Arabic"},
    "turkey":               {"currency": "TRY", "language": "Turkish"},
    "israel":               {"currency": "ILS", "language": "Hebrew"},
    "georgia":              {"currency": "GEL", "language": "Georgian"},
    # Europe
    "france":               {"currency": "EUR", "language": "French"},
    "germany":              {"currency": "EUR", "language": "German"},
    "italy":                {"currency": "EUR", "language": "Italian"},
    "spain":                {"currency": "EUR", "language": "Spanish"},
    "portugal":             {"currency": "EUR", "language": "Portuguese"},
    "greece":               {"currency": "EUR", "language": "Greek"},
    "uk":                   {"currency": "GBP", "language": "English"},
    "united kingdom":       {"currency": "GBP", "language": "English"},
    "ireland":              {"currency": "EUR", "language": "Irish"},
    "netherlands":          {"currency": "EUR", "language": "Dutch"},
    "belgium":              {"currency": "EUR", "language": "Dutch"},
    "switzerland":          {"currency": "CHF", "language": "German"},
    "austria":              {"currency": "EUR", "language": "German"},
    "czech republic":       {"currency": "CZK", "language": "Czech"},
    "hungary":              {"currency": "HUF", "language": "Hungarian"},
    "poland":               {"currency": "PLN", "language": "Polish"},
    "croatia":              {"currency": "EUR", "language": "Croatian"},
    "sweden":               {"currency": "SEK", "language": "Swedish"},
    "norway":               {"currency": "NOK", "language": "Norwegian"},
    "denmark":              {"currency": "DKK", "language": "Danish"},
    "finland":              {"currency": "EUR", "language": "Finnish"},
    "russia":               {"currency": "RUB", "language": "Russian"},
    "albania":              {"currency": "ALL", "language": "Albanian"},
    "serbia":               {"currency": "RSD", "language": "Serbian"},
    "north macedonia":      {"currency": "MKD", "language": "Macedonian"},
    # Americas
    "usa":                  {"currency": "USD", "language": "English"},
    "united states":        {"currency": "USD", "language": "English"},
    "canada":               {"currency": "CAD", "language": "English"},
    "mexico":               {"currency": "MXN", "language": "Spanish"},
    "brazil":               {"currency": "BRL", "language": "Portuguese"},
    "argentina":            {"currency": "ARS", "language": "Spanish"},
    "peru":                 {"currency": "PEN", "language": "Spanish"},
    "colombia":             {"currency": "COP", "language": "Spanish"},
    "chile":                {"currency": "CLP", "language": "Spanish"},
    "costa rica":           {"currency": "CRC", "language": "Spanish"},
    "cuba":                 {"currency": "CUP", "language": "Spanish"},
    "jamaica":              {"currency": "JMD", "language": "English"},
    "bahamas":              {"currency": "BSD", "language": "English"},
    # Africa
    "kenya":                {"currency": "KES", "language": "Swahili"},
    "ethiopia":             {"currency": "ETB", "language": "Amharic"},
    "tanzania":             {"currency": "TZS", "language": "Swahili"},
    "morocco":              {"currency": "MAD", "language": "Arabic"},
    "egypt":                {"currency": "EGP", "language": "Arabic"},
    "south africa":         {"currency": "ZAR", "language": "Zulu"},
    "nigeria":              {"currency": "NGN", "language": "English"},
}


def fetch_country_info(city: str, country: str) -> dict:
    """
    Currency code, exchange rate, language (static lookup), and timezone
    (Open-Meteo geocoding — same free API used for climate, no key needed).
    restcountries.com was removed after their v3 API was deprecated in 2025.
    """
    log.info(f"[Country] {country}")
    result = {
        "currency_code": None,
        "exchange_rate_usd": None,
        "language": None,
        "timezone": None,
    }

    info = COUNTRY_INFO_STATIC.get(country.lower(), {})
    currency_code = info.get("currency")
    result["currency_code"] = currency_code
    result["language"] = info.get("language")

    # Timezone via Open-Meteo geocoding (same free API used for climate).
    # Fetch up to 5 results and prefer the one whose country name matches —
    # city names like "Bali" appear in multiple countries, so the first result
    # may be wrong without a country filter.
    try:
        r = safe_get(f"{OPEN_METEO_GEOCODE}?name={requests.utils.quote(city)}&count=5")
        if r:
            geo_results = r.json().get("results", [])
            if geo_results:
                country_lower = country.lower()
                match = next(
                    (g for g in geo_results if g.get("country", "").lower() == country_lower),
                    geo_results[0],
                )
                result["timezone"] = match.get("timezone")
    except Exception as e:
        log.warning(f"[Country] Timezone lookup failed for {city}: {e}")

    if not currency_code:
        log.warning(f"[Country] No currency in static dict for '{country}' — add it to COUNTRY_INFO_STATIC")
        return result

    if currency_code == "USD":
        result["exchange_rate_usd"] = 1.0
        return result

    r2 = safe_get(f"{FRANKFURTER_BASE}?from={currency_code}&to=USD")
    if r2:
        rate = r2.json().get("rates", {}).get("USD")
        if rate:
            result["exchange_rate_usd"] = rate

    return result


# Simplified visa-status lookup. Visa rules vary by traveller nationality —
# this gives a general signal only; always direct users to verify.
VISA_FREE_OR_EVISA_COUNTRIES = {
    "uk", "united kingdom", "france", "germany", "italy", "spain", "portugal",
    "japan", "south korea", "singapore", "usa", "united states", "canada",
    "australia", "new zealand", "netherlands", "switzerland",
}


def get_visa_status(country: str) -> str:
    c = country.lower()
    if c in VISA_ON_ARRIVAL:
        return "Visa on arrival / e-visa for many nationalities"
    if c in VISA_FREE_OR_EVISA_COUNTRIES:
        return "Visa-free or e-visa for most Western passports"
    return "Varies by nationality — check requirements"


def compute_budget_breakdown(nb: dict) -> dict:
    """
    Daily budget estimate (USD) for backpacker / mid-range / luxury,
    scaled from Numbeo's cost-of-living index (NYC = 100 baseline).
    """
    result = {
        "daily_budget_backpacker": None,
        "daily_budget_midrange": None,
        "daily_budget_luxury": None,
    }
    col_index = (nb or {}).get("col_index")
    if not col_index:
        return result

    scale = col_index / 100
    # NYC-baseline daily spend reference points (USD)
    result["daily_budget_backpacker"] = round(70 * scale, 0)
    result["daily_budget_midrange"]   = round(150 * scale, 0)
    result["daily_budget_luxury"]     = round(400 * scale, 0)
    return result


def fetch_airport_info(city: str, country: str) -> dict:
    """
    Nearest major airport — AviationStack primary, AeroDataBox (RapidAPI)
    as substitute if no AviationStack key or the call fails.
    """
    log.info(f"[Airport] {city}, {country}")
    result = {"nearest_airport_name": None, "nearest_airport_iata": None}

    # ── Primary: AviationStack ──
    if AVIATIONSTACK_API_KEY:
        try:
            r = requests.get(
                "http://api.aviationstack.com/v1/airports",
                params={"access_key": AVIATIONSTACK_API_KEY, "search": city},
                timeout=20,
            )
            if r.status_code == 200:
                data = r.json().get("data", [])
                if data:
                    result["nearest_airport_name"] = data[0].get("airport_name")
                    result["nearest_airport_iata"] = data[0].get("iata_code")
                    return result
            else:
                log.warning(f"AviationStack returned {r.status_code}: {r.text[:150]}")
        except Exception as e:
            log.warning(f"AviationStack error: {e}")

    # ── Substitute: AeroDataBox via RapidAPI ──
    if AERODATABOX_API_KEY:
        try:
            r = requests.get(
                f"https://{AERODATABOX_HOST}/airports/search/term",
                params={"q": city, "limit": 1},
                headers={
                    "X-RapidAPI-Key": AERODATABOX_API_KEY,
                    "X-RapidAPI-Host": AERODATABOX_HOST,
                },
                timeout=20,
            )
            if r.status_code == 200:
                items = r.json()
                if items:
                    result["nearest_airport_name"] = items[0].get("name")
                    result["nearest_airport_iata"] = items[0].get("iata")
            else:
                log.warning(f"AeroDataBox returned {r.status_code}: {r.text[:150]}")
        except Exception as e:
            log.warning(f"AeroDataBox error: {e}")

    if not AVIATIONSTACK_API_KEY and not AERODATABOX_API_KEY:
        log.warning("No AVIATIONSTACK_API_KEY or AERODATABOX_API_KEY in .env — skipping airport lookup")

    return result


WIKIVOYAGE_SUMMARY = "https://en.wikivoyage.org/api/rest_v1/page/summary"
WIKIVOYAGE_API     = "https://en.wikivoyage.org/w/api.php"

# Each Wikivoyage section should only pull its OWN listing-template type
# (plus the generic 'listing'/'marker'). Without this, a "City Passes"
# subsection inside == See == (using {{buy|...}}) gets misread as
# attractions, etc.
SECTION_TEMPLATE_TYPES = {
    "see": ("see", "listing", "marker"),
    "do":  ("do", "listing", "marker"),
    "eat": ("eat", "listing", "marker"),
}


def _build_listing_re(template_types: tuple) -> re.Pattern:
    type_alt = "|".join(template_types)
    return re.compile(
        r"\{\{\s*(?:" + type_alt + r")\b[^{}]*?\bname\s*=\s*([^|{}\n]+)",
        re.IGNORECASE,
    )


LISTING_NAME_RES = {key: _build_listing_re(types) for key, types in SECTION_TEMPLATE_TYPES.items()}

# Discount/sightseeing-pass products that sometimes appear inside a "See"
# section's "City Passes" subsection — these are products, not landmarks,
# so filter them out regardless of which template they were tagged with.
NON_LANDMARK_KEYWORDS = (
    "citypass", "city pass", "sightseeing pass", "sightseeing card",
    "city card", "explorer pass", "tourist pass", "discount card",
    "attraction pass", "go city", "gocity",
)


def _is_non_landmark(name: str) -> bool:
    n = name.lower()
    return any(kw in n for kw in NON_LANDMARK_KEYWORDS)


def fetch_wikivoyage_wikitext(title: str) -> Optional[str]:
    """Fetch raw wikitext for a Wikivoyage page via the MediaWiki API."""
    try:
        r = requests.get(
            WIKIVOYAGE_API,
            params={
                "action": "parse",
                "page": title,
                "prop": "wikitext",
                "format": "json",
                "formatversion": "2",
            },
            headers=HEADERS,
            timeout=20,
        )
        if r.status_code == 200:
            return r.json().get("parse", {}).get("wikitext")
        log.warning(f"[Wikivoyage] wikitext returned {r.status_code} for '{title}'")
    except Exception as e:
        log.warning(f"[Wikivoyage] wikitext error for '{title}': {e}")
    return None


def extract_wikitext_section(wikitext: str, section_name: str) -> Optional[str]:
    """Extract the raw content of a `== Section ==` heading from wikitext."""
    pattern = rf"==\s*{re.escape(section_name)}\s*==\n(.*?)(?=\n==[^=]|\Z)"
    match = re.search(pattern, wikitext, re.IGNORECASE | re.DOTALL)
    if not match:
        return None
    content = match.group(1).strip()
    return content or None


def extract_listing_names(section_text: Optional[str], kind: str, limit: int = 8) -> Optional[str]:
    """
    Pull `name=` values out of listing templates within a section, restricted
    to the template type matching `kind` ('see' -> {{see|...}}, 'do' ->
    {{do|...}}, 'eat' -> {{eat|...}}, plus generic {{listing|...}}/{{marker|...}}).
    Filters out discount-pass products (NON_LANDMARK_KEYWORDS), dedupes, and
    joins into a comma-separated string. Returns None if the section is
    missing or has no qualifying listings.
    """
    if not section_text:
        return None
    pattern = LISTING_NAME_RES.get(kind)
    if pattern is None:
        return None
    names = pattern.findall(section_text)
    seen, ordered = set(), []
    for n in (name.strip() for name in names):
        if not n or n.lower() in seen or _is_non_landmark(n):
            continue
        seen.add(n.lower())
        ordered.append(n)
    return ", ".join(ordered[:limit]) if ordered else None


def find_wikivoyage_article(city: str, country: str) -> Optional[dict]:
    """
    Find the best CITY-level Wikivoyage article summary.

    Explicitly EXCLUDES:
      - Country-level pages (e.g. "United States") — these have generic,
        country-wide intro copy that's wrong for a city page.
      - District / sub-page articles (titles containing "/", e.g.
        "New York City/Lower Manhattan") — these are hyperlocal and don't
        represent the destination's main article.

    Strategy:
      1. Try a few direct title guesses, "{city} City" first (handles
         cases like "New York" -> state vs "New York City" -> the actual
         city article).
      2. Fall back to the MediaWiki search API, filtered the same way.

    Returns the page-summary dict (title, extract, content_urls), or None
    if no acceptable city-level article exists.
    """
    same_as_country = city.strip().lower() == country.strip().lower()

    def is_acceptable(title: str) -> bool:
        if "/" in title:
            return False  # district/sub-page article
        if not same_as_country and title.strip().lower() == country.strip().lower():
            return False  # country-level page when we wanted a city
        return True

    def try_summary(title: str) -> Optional[dict]:
        try:
            r = requests.get(
                f"{WIKIVOYAGE_SUMMARY}/{requests.utils.quote(title)}",
                headers=HEADERS,
                timeout=15,
            )
            if r.status_code == 200:
                data = r.json()
                if data.get("extract") and data.get("type") != "disambiguation":
                    resolved = data.get("title", title)
                    if is_acceptable(resolved):
                        return data
                    log.info(f"[Wikivoyage] Rejected '{resolved}' for {city} (country/district page)")
        except Exception as e:
            log.warning(f"[Wikivoyage] error for '{title}': {e}")
        return None

    # 1. Direct title guesses
    direct_candidates = [f"{city} City", city, f"{city}, {country}", f"{city} ({country})"]
    for title in direct_candidates:
        data = try_summary(title)
        if data:
            return data

    # 2. MediaWiki search fallback, filtered the same way
    try:
        r = requests.get(
            WIKIVOYAGE_API,
            params={
                "action": "query",
                "list": "search",
                "srsearch": city,
                "srnamespace": 0,
                "srlimit": 5,
                "format": "json",
                "formatversion": "2",
            },
            headers=HEADERS,
            timeout=15,
        )
        if r.status_code == 200:
            for hit in r.json().get("query", {}).get("search", []):
                title = hit.get("title", "")
                if not is_acceptable(title):
                    continue
                data = try_summary(title)
                if data:
                    return data
    except Exception as e:
        log.warning(f"[Wikivoyage] search error for '{city}': {e}")

    return None


def fetch_wikivoyage(city: str, country: str) -> dict:
    """
    PRIMARY source for destination "See / Do / Eat" content.

    1. Resolves the best CITY-level Wikivoyage article (never a country
       page or a district sub-page — see find_wikivoyage_article) for
       display NAME + description + URL.
    2. Fetches that article's wikitext and extracts the See/Do/Eat
       sections, pulling out individual listing names (wv_see, wv_do, wv_eat).

    Free, no API key. If no acceptable city-level article exists, all
    fields stay None — wv_see/wv_do/wv_eat then rely entirely on the
    Geoapify fallback in apply_geoapify_fallback().
    """
    log.info(f"[Wikivoyage] {city}, {country}")
    result = {
        "wikivoyage_title": None,
        "wikivoyage_summary": None,
        "wikivoyage_url": None,
        "wv_see": None,
        "wv_do": None,
        "wv_eat": None,
    }

    article = find_wikivoyage_article(city, country)
    if not article:
        log.warning(
            f"[Wikivoyage] No city-level article found for {city}, {country} "
            f"(country/district pages excluded) — wv_see/wv_do/wv_eat will rely on Geoapify"
        )
        return result

    result["wikivoyage_title"] = article.get("title")
    result["wikivoyage_summary"] = article.get("extract")
    result["wikivoyage_url"] = (article.get("content_urls") or {}).get("desktop", {}).get("page")

    wikitext = fetch_wikivoyage_wikitext(article.get("title"))
    if wikitext:
        result["wv_see"] = extract_listing_names(extract_wikitext_section(wikitext, "See"), "see")
        result["wv_do"]  = extract_listing_names(extract_wikitext_section(wikitext, "Do"), "do")
        result["wv_eat"] = extract_listing_names(extract_wikitext_section(wikitext, "Eat"), "eat")

    return result


def _geoapify_request(lat: float, lon: float, category_key: str, limit: int) -> Optional[list]:
    """
    Shared Geoapify Places request. Returns the raw `features` list, or
    None on missing key / error / non-200. `category_key` is a key into
    GEOAPIFY_CATEGORIES (e.g. 'see', 'do', 'eat', 'coworking').
    """
    if not GEOAPIFY_API_KEY:
        return None

    categories = GEOAPIFY_CATEGORIES.get(category_key)
    if not categories:
        return None

    try:
        r = requests.get(
            GEOAPIFY_PLACES,
            params={
                "categories": categories,
                "filter": f"circle:{lon},{lat},{GEOAPIFY_RADIUS_M}",
                "bias": f"proximity:{lon},{lat}",
                "limit": limit,
                "apiKey": GEOAPIFY_API_KEY,
            },
            timeout=20,
        )
        if r.status_code == 200:
            return r.json().get("features", [])
        log.warning(f"[Geoapify] '{category_key}' returned {r.status_code}: {r.text[:150]}")
    except Exception as e:
        log.warning(f"[Geoapify] '{category_key}' error: {e}")
    return None


def fetch_geoapify_places(lat: float, lon: float, kind: str, limit: int = 8) -> Optional[str]:
    """
    Query Geoapify Places for a category of POIs near (lat, lon) and return
    a comma-separated list of place names. `kind` is one of 'see', 'do', 'eat'.
    """
    if not GEOAPIFY_API_KEY:
        log.warning("[Geoapify] No GEOAPIFY_API_KEY in .env — cannot fill Wikivoyage gaps")
        return None

    features = _geoapify_request(lat, lon, kind, limit)
    if features is None:
        return None

    names, seen = [], set()
    for f in features:
        name = (f.get("properties") or {}).get("name")
        if name is None:
            continue
        name = str(name).strip()
        if name and name.lower() not in seen:
            seen.add(name.lower())
            names.append(name)
    return ", ".join(names) if names else None


def fetch_geoapify_coworking_count(lat: float, lon: float, limit: int = 50) -> Optional[int]:
    """
    Count coworking spaces (Geoapify category 'office.coworking') within
    GEOAPIFY_RADIUS_M of (lat, lon). Used as the primary digital-nomad
    "coworking density" signal, replacing the old NomadList actor.

    The count is capped at `limit` (Geoapify's per-request max for this
    use case) — treat it as "at least N", which is fine for log-scaling.
    """
    if not GEOAPIFY_API_KEY:
        return None

    features = _geoapify_request(lat, lon, "coworking", limit)
    if features is None:
        return None
    return len(features)


MIN_WIKIVOYAGE_LISTINGS = 3  # below this count, Geoapify supplements the list


def _listing_count(value: Optional[str]) -> int:
    if not value:
        return 0
    return len([x for x in value.split(",") if x.strip()])


def apply_geoapify_fallback(wv_result: dict, city: str, coords: Optional[tuple]) -> dict:
    """
    FALLBACK / SUPPLEMENT: for any of wv_see / wv_do / wv_eat that Wikivoyage
    returned EMPTY or with fewer than MIN_WIKIVOYAGE_LISTINGS items (e.g. a
    "huge city" main article with only 1-2 listing-template entries), query
    Geoapify Places (by coordinates + category) and merge in extra names.

    Wikivoyage items are always kept and listed first — Geoapify only adds
    additional names, never removes or reorders what Wikivoyage already found.

    `coords` is (lat, lon), computed once per destination by the caller and
    shared with the nomad-pillar coworking lookup to avoid geocoding twice.
    """
    needs_fill = {
        k: f"wv_{k}" for k in ("see", "do", "eat")
        if _listing_count(wv_result.get(f"wv_{k}")) < MIN_WIKIVOYAGE_LISTINGS
    }
    if not needs_fill:
        return wv_result

    if not GEOAPIFY_API_KEY:
        log.warning("[Geoapify] No GEOAPIFY_API_KEY in .env — leaving sparse Wikivoyage results as-is")
        return wv_result

    if not coords:
        log.warning(f"[Geoapify] No coordinates available for {city} — cannot supplement")
        return wv_result
    lat, lon = coords

    for kind, col in needs_fill.items():
        existing_raw = wv_result.get(col)
        existing = [n.strip() for n in (existing_raw.split(",") if existing_raw else []) if n.strip()]
        log.info(
            f"[Geoapify] wv_{kind} has only {len(existing)} Wikivoyage listing(s) for {city} "
            f"— supplementing via Geoapify"
        )

        geo_raw = fetch_geoapify_places(lat, lon, kind)
        geo_names = [n.strip() for n in (geo_raw.split(",") if geo_raw else []) if n.strip()]

        seen, merged = set(), []
        for n in existing + geo_names:
            if n.lower() not in seen:
                seen.add(n.lower())
                merged.append(n)

        wv_result[col] = ", ".join(merged[:8]) if merged else None
        time.sleep(random.uniform(0.5, 1))

    return wv_result


def fetch_seo_keyword_data(city: str, country: str) -> dict:
    """
    SEO keyword data via Ahrefs API v3 Keywords Explorer 'overview' endpoint.

    Requires AHREFS_API_KEY (paid plan — Ahrefs API is not available on free
    plans). Each request costs a minimum of 50 API units regardless of how
    many keywords/fields are requested, so we bundle 3 candidate keywords
    per destination into ONE request.

    Docs: https://docs.ahrefs.com/api/reference/keywords-explorer
    """
    log.info(f"[SEO] {city}, {country}")
    result = {
        "seo_search_volume": None,
        "seo_keyword_difficulty": None,
        "seo_cpc": None,
        "seo_top_related_query": None,
    }

    if not AHREFS_API_KEY:
        log.warning("[SEO] No AHREFS_API_KEY in .env — skipping SEO keyword data")
        return result

    primary_keyword = f"{city} travel"
    keywords = [primary_keyword, f"{city} vacation", f"things to do in {city}"]

    try:
        r = requests.get(
            f"{AHREFS_BASE}/keywords-explorer/overview",
            headers={
                "Authorization": f"Bearer {AHREFS_API_KEY}",
                "Accept": "application/json",
            },
            params={
                "country": "us",
                "keywords": ",".join(keywords),
                "select": "keyword,volume,difficulty,cpc,traffic_potential",
            },
            timeout=30,
        )
        if r.status_code == 200:
            rows = r.json().get("keywords", [])
            if rows:
                primary = next(
                    (k for k in rows if k.get("keyword", "").lower() == primary_keyword.lower()),
                    rows[0],
                )
                result["seo_search_volume"]     = primary.get("volume")
                result["seo_keyword_difficulty"] = primary.get("difficulty")
                result["seo_cpc"]               = primary.get("cpc")

                # Highest-volume keyword among the candidates = top related query
                top = max(rows, key=lambda k: k.get("volume") or 0)
                result["seo_top_related_query"] = top.get("keyword")
        elif r.status_code == 401:
            log.warning("[SEO] Ahrefs 401 — check AHREFS_API_KEY and that your plan includes API access")
        else:
            log.warning(f"[SEO] Ahrefs returned {r.status_code}: {r.text[:200]}")
    except Exception as e:
        log.warning(f"[SEO] Ahrefs error for {city}: {e}")

    return result


def get_power_plug(country: str) -> Optional[str]:
    """Return the power plug type(s) for a country via static lookup."""
    return POWER_PLUG_TYPES.get(country.lower())


def fetch_claude_guide_fields(city: str, country: str) -> dict:
    """
    Generate 4 narrative destination-guide fields via a single Claude API call.
    Returns all-None if ANTHROPIC_API_KEY is not set or the call fails.

    Fields returned:
      - getting_around: main in-city transport options (2-3 sentences)
      - local_cuisine: 2-3 signature dishes/drinks with brief descriptions
      - tipping_culture: local tipping norms (1-2 sentences)
      - safety_tips: general safety level and key traveller precautions (1-2 sentences)
    """
    result = {
        "getting_around": None,
        "local_cuisine": None,
        "tipping_culture": None,
        "safety_tips": None,
    }

    if not ANTHROPIC_API_KEY:
        log.warning("[Claude] No ANTHROPIC_API_KEY in .env — skipping AI guide fields")
        return result

    log.info(f"[Claude] Generating guide fields for {city}, {country}")
    prompt = (
        f"You are a travel guide expert. For the destination {city} in {country}, "
        f"provide a JSON object with exactly these 4 fields:\n"
        f"- \"getting_around\": 2-3 sentences describing the main ways to get around "
        f"the city (public transport, taxis, rideshare, tuk-tuks, etc.)\n"
        f"- \"local_cuisine\": 2-3 signature local dishes or drinks with a brief "
        f"description of what makes each special\n"
        f"- \"tipping_culture\": 1-2 sentences on local tipping norms and expectations\n"
        f"- \"safety_tips\": 1-2 sentences on general safety level and the single most "
        f"important precaution for travellers\n\n"
        f"Respond with ONLY valid JSON — no markdown, no code fences, no explanation."
    )

    try:
        client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
        message = client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=512,
            messages=[{"role": "user", "content": prompt}],
        )
        raw = message.content[0].text.strip()
        # Strip markdown code fences if the model wraps its output
        clean = re.sub(r"^```(?:json)?\s*", "", raw)
        clean = re.sub(r"\s*```$", "", clean).strip()
        parsed = json.loads(clean)
        for key in result:
            if key in parsed and isinstance(parsed[key], str):
                result[key] = parsed[key].strip()
    except json.JSONDecodeError as e:
        log.warning(f"[Claude] JSON parse error for {city}: {e} — raw: {raw[:200]}")
    except Exception as e:
        log.warning(f"[Claude] API error for {city}: {e}")

    return result


def fetch_guide_info(city: str, country: str, nb: dict, coords: Optional[tuple], skip: Optional[list] = None) -> dict:
    """
    Bundle travel-guide (non-scored) metadata.

    NOTE: SEO keyword data (Ahrefs) is NOT fetched here — it's fetched once
    per destination in run_pipeline() and shared with score_buzz() (the
    "social volume" half of the buzz pillar now uses seo_search_volume).
    Fetching it here too would double the Ahrefs API cost per destination.
    """
    skip = skip or []
    guide = {}
    try:
        guide.update(fetch_climate(city, country))
    except Exception as e:
        log.error(f"[Guide] climate failed for {city}: {e}")
    time.sleep(random.uniform(1, 2))
    try:
        guide.update(fetch_country_info(city, country))
    except Exception as e:
        log.error(f"[Guide] country-info failed for {city}: {e}")
    guide["visa_status"] = get_visa_status(country)
    guide["power_plug_type"] = get_power_plug(country)
    guide.update(compute_budget_breakdown(nb))
    time.sleep(random.uniform(1, 2))
    try:
        guide.update(fetch_airport_info(city, country))
    except Exception as e:
        log.error(f"[Guide] airport failed for {city}: {e}")
    time.sleep(random.uniform(1, 2))
    try:
        wv = fetch_wikivoyage(city, country)
        wv = apply_geoapify_fallback(wv, city, coords)
        guide.update(wv)
    except Exception as e:
        log.error(f"[Guide] wikivoyage/geoapify failed for {city}: {e}")
    if "ai" not in skip:
        time.sleep(random.uniform(0.5, 1))
        try:
            guide.update(fetch_claude_guide_fields(city, country))
        except Exception as e:
            log.error(f"[Guide] claude fields failed for {city}: {e}")
    return guide


# ─────────────────────────────────────────────
# COMPOSITE SCORE
# ─────────────────────────────────────────────

def compute_composite(scores: dict) -> Optional[float]:
    """Weighted composite /100. Renormalises if any pillar is missing."""
    mapping = {
        "sentiment":      scores.get("sentiment_score"),
        "affordability":  scores.get("affordability_score"),
        "infrastructure": scores.get("infrastructure_score"),
        "nomad":          scores.get("nomad_friendliness_score"),
        "buzz":           scores.get("buzz_score"),
    }
    available = {k: v for k, v in mapping.items() if v is not None}
    if not available:
        return None
    total_weight = sum(WEIGHTS[k] for k in available)
    composite = sum(WEIGHTS[k] * v for k, v in available.items()) / total_weight
    return round(composite, 2)


# ─────────────────────────────────────────────
# RANK EXPLANATION (rule-based)
# ─────────────────────────────────────────────

HIGH_THRESHOLD = 70
LOW_THRESHOLD  = 40

PILLAR_LABELS = {
    "sentiment":      "traveller sentiment",
    "affordability":  "affordability",
    "infrastructure": "tourism infrastructure",
    "nomad":          "digital nomad friendliness",
    "buzz":           "social & cultural buzz",
}

HIGH_PHRASES = {
    "sentiment":      "strong traveller reviews",
    "affordability":  "high affordability",
    "infrastructure": "rich tourism infrastructure",
    "nomad":          "a strong digital nomad scene",
    "buzz":           "high social & cultural buzz",
}
LOW_PHRASES = {
    "sentiment":      "weak traveller sentiment",
    "affordability":  "low affordability (expensive)",
    "infrastructure": "limited tourism infrastructure",
    "nomad":          "a weak digital nomad scene",
    "buzz":           "low social & cultural buzz",
}


def generate_rank_explanation(scores: dict) -> str:
    """
    Build a short rule-based summary explaining why a destination
    scored the way it did, based on its pillar scores vs thresholds.
    """
    mapping = {
        "sentiment":      scores.get("sentiment_score"),
        "affordability":  scores.get("affordability_score"),
        "infrastructure": scores.get("infrastructure_score"),
        "nomad":          scores.get("nomad_friendliness_score"),
        "buzz":           scores.get("buzz_score"),
    }
    available = {k: v for k, v in mapping.items() if v is not None}

    if not available:
        return "Not enough data to generate an explanation."

    ranked = sorted(available.items(), key=lambda kv: kv[1], reverse=True)

    strengths = [k for k, v in ranked if v >= HIGH_THRESHOLD][:2]
    weaknesses = [k for k, v in ranked if v <= LOW_THRESHOLD]
    weaknesses = weaknesses[-2:] if weaknesses else []

    def join_phrases(keys: list, phrase_map: dict) -> str:
        phrases = [phrase_map[k] for k in keys]
        if len(phrases) == 1:
            return phrases[0]
        if len(phrases) == 2:
            return f"{phrases[0]} and {phrases[1]}"
        return ", ".join(phrases[:-1]) + f", and {phrases[-1]}"

    parts = []

    if strengths:
        strength_text = join_phrases(strengths, HIGH_PHRASES)
        strength_text = strength_text[0].upper() + strength_text[1:]
        parts.append(strength_text)

    if weaknesses:
        weakness_text = join_phrases(weaknesses, LOW_PHRASES)
        if parts:
            return f"{parts[0]}, but {weakness_text}."
        else:
            weakness_text = weakness_text[0].upper() + weakness_text[1:]
            return f"{weakness_text}."

    if not parts:
        if len(ranked) == 1:
            only_pillar, only_score = ranked[0]
            return (
                f"Scored on {PILLAR_LABELS[only_pillar]} only ({only_score}) — "
                f"other pillars are missing data for this destination."
            )
        top_pillar, top_score = ranked[0]
        bottom_pillar, bottom_score = ranked[-1]
        if top_pillar == bottom_pillar or top_score == bottom_score:
            return (
                f"Balanced across the board, with all scored pillars in the "
                f"mid-range (around {top_score})."
            )
        return (
            f"Balanced across the board, with relatively higher "
            f"{PILLAR_LABELS[top_pillar]} ({top_score}) and "
            f"relatively lower {PILLAR_LABELS[bottom_pillar]} ({bottom_score})."
        )

    return parts[0] + "."


# ─────────────────────────────────────────────
# CSV MANAGEMENT
# ─────────────────────────────────────────────

SCORE_COLUMNS = [
    # Sentiment
    "tripadvisor_rating", "tripadvisor_reviews", "sentiment_score",
    # Affordability
    "numbeo_col_index", "numbeo_restaurant_index", "numbeo_local_purchasing", "affordability_score",
    # Infrastructure
    "tripadvisor_attraction_count", "tripadvisor_attraction_avg_rating", "infrastructure_score",
    # Nomad
    "nomad_wifi_speed_mbps", "nomad_coworking_count", "visa_ease_bonus", "nomad_friendliness_score",
    # Buzz
    "timeout_rank", "cntraveller_rank", "buzz_score",
    # Travel guide metadata (display-only, not scored)
    "avg_temp_c", "total_rainfall_mm", "best_months_to_visit",
    "currency_code", "exchange_rate_usd", "language", "timezone",
    "visa_status", "power_plug_type",
    "daily_budget_backpacker", "daily_budget_midrange", "daily_budget_luxury",
    "nearest_airport_name", "nearest_airport_iata",
    # Wikivoyage (display name + description + See/Do/Eat, Geoapify fallback)
    "wikivoyage_title", "wikivoyage_summary", "wikivoyage_url",
    "wv_see", "wv_do", "wv_eat",
    # SEO keyword data (Ahrefs)
    "seo_search_volume", "seo_keyword_difficulty", "seo_cpc", "seo_top_related_query",
    # Claude AI narrative fields
    "getting_around", "local_cuisine", "tipping_culture", "safety_tips",
    # Final
    "destination_score", "destination_rank", "rank_explanation", "last_updated",
]

STRING_COLUMNS = [
    "last_updated", "rank_explanation",
    "best_months_to_visit", "currency_code", "language", "timezone",
    "visa_status", "power_plug_type",
    "nearest_airport_name", "nearest_airport_iata",
    "wikivoyage_title", "wikivoyage_summary", "wikivoyage_url",
    "wv_see", "wv_do", "wv_eat",
    "seo_top_related_query",
    "getting_around", "local_cuisine", "tipping_culture", "safety_tips",
]


def load_csv(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        log.error(f"CSV not found: {csv_path}")
        sys.exit(1)
    df = pd.read_csv(csv_path, encoding="utf-8-sig", on_bad_lines="skip")
    for col in ["destination", "city", "country"]:
        if col not in df.columns:
            log.error(f"CSV is missing required column: '{col}'")
            sys.exit(1)
    for col in SCORE_COLUMNS:
        if col not in df.columns:
            df[col] = None
    for col in STRING_COLUMNS:
        if col in df.columns:
            df[col] = df[col].astype(object)
    return df


def save_csv(df: pd.DataFrame, csv_path: str):
    import csv as _csv
    df.to_csv(csv_path, index=False, quoting=_csv.QUOTE_ALL)
    log.info(f"Saved → {csv_path}")


def rerank(df: pd.DataFrame) -> pd.DataFrame:
    scored = df["destination_score"].notna()
    df.loc[scored, "destination_rank"] = (
        df.loc[scored, "destination_score"]
        .rank(ascending=False, method="min")
        .astype("Int64")
    )
    return df


# ─────────────────────────────────────────────
# MAIN PIPELINE — batched fetch, then per-destination scoring
# ─────────────────────────────────────────────

def run_pipeline(df: pd.DataFrame, targets: list, skip: list, csv_path: str) -> pd.DataFrame:
    destinations = []
    for idx in targets:
        destinations.append({
            "idx": idx,
            "destination": df.at[idx, "destination"],
            "city": str(df.at[idx, "city"]).strip(),
            "country": str(df.at[idx, "country"]).strip(),
        })

    if not destinations:
        log.info("Nothing to do.")
        return df

    needs_ta    = not ("sentiment" in skip and "infrastructure" in skip)
    needs_nb    = not ("affordability" in skip and "nomad" in skip and "guide" in skip)
    needs_buzz  = "buzz" not in skip
    needs_nomad = "nomad" not in skip

    if needs_nomad and not GEOAPIFY_API_KEY:
        log.warning(
            "[Nomad] GEOAPIFY_API_KEY is not set in .env — nomad_coworking_count "
            "will be None for all destinations. Combined with nomad_wifi_speed_mbps "
            "being best-effort from Numbeo (often also None — see [Numbeo] diagnostic "
            "log), nomad_friendliness_score may end up blank for most/all destinations. "
            "Set GEOAPIFY_API_KEY (free tier: 3,000 req/day) to fix this."
        )

    def _missing_ta(d):
        return pd.isna(df.at[d["idx"], "tripadvisor_attraction_count"])

    def _missing_nb(d):
        return pd.isna(df.at[d["idx"], "numbeo_col_index"])

    def _missing_guide(d):
        return pd.isna(df.at[d["idx"], "wikivoyage_title"])

    def _missing_ai(d):
        return pd.isna(df.at[d["idx"], "getting_around"])

    def _missing_buzz(d):
        return pd.isna(df.at[d["idx"], "buzz_score"])

    # Only call each API for destinations that don't already have the data
    ta_targets   = [d for d in destinations if needs_ta   and _missing_ta(d)]
    nb_targets   = [d for d in destinations if needs_nb   and _missing_nb(d)]
    buzz_targets = [d for d in destinations if needs_buzz and _missing_buzz(d)]

    skipped = len(destinations) - max(len(ta_targets), len(nb_targets), len(buzz_targets), 1)
    if skipped > 0:
        log.info(f"[Smart skip] {skipped} destination(s) already have data — skipping their API calls")

    ta_data, nb_data, editorial = {}, {}, {}

    if ta_targets:
        ta_data = fetch_tripadvisor_batch(ta_targets)
        time.sleep(INTER_CALL_DELAY)
    elif needs_ta:
        log.info("[TripAdvisor] All destinations already have data — skipping")

    if nb_targets:
        nb_data = fetch_numbeo_batch(nb_targets)
        time.sleep(INTER_CALL_DELAY)
    elif needs_nb:
        log.info("[Numbeo] All destinations already have data — skipping")

    if buzz_targets:
        editorial = fetch_editorial_rankings()
    elif needs_buzz:
        log.info("[Editorial] All destinations already have buzz scores — skipping")

    # ── Per-destination scoring (local, fast — no extra Apify calls) ──
    for d in destinations:
        idx, dest, city, country = d["idx"], d["destination"], d["city"], d["country"]
        log.info(f"─── Scoring {dest} ───")

        ta = ta_data.get(idx, {})
        nb = nb_data.get(idx, {})
        all_scores = {}

        try:
            # Geocode once, reuse for both the nomad pillar's coworking
            # count and the guide's Geoapify See/Do/Eat fallback.
            coords = None
            if ("nomad" not in skip) or ("guide" not in skip):
                coords = geocode_city(city, country)
                if not coords:
                    log.warning(f"[Geocode] Could not geocode {city}, {country}")

            if "sentiment" not in skip:
                all_scores.update(score_sentiment(ta))
            if "affordability" not in skip:
                all_scores.update(score_affordability(nb))
            if "infrastructure" not in skip:
                all_scores.update(score_infrastructure(ta))
            if "nomad" not in skip:
                coworking_count = fetch_geoapify_coworking_count(*coords) if coords else None
                all_scores.update(score_nomad(city, country, nb, coworking_count))

            seo = {}
            if (needs_buzz and _missing_buzz(d)) or ("guide" not in skip and pd.isna(df.at[idx, "seo_search_volume"])):
                seo = fetch_seo_keyword_data(city, country)

            if "buzz" not in skip:
                all_scores.update(score_buzz(city, country, editorial, seo))
            if "guide" not in skip:
                effective_skip = list(skip)
                if not _missing_guide(d):
                    log.info(f"[Guide] {dest}: wikivoyage already filled — skipping guide fetch")
                    effective_skip.append("guide")
                elif not _missing_ai(d):
                    log.info(f"[Guide] {dest}: AI fields already filled — skipping Claude")
                    effective_skip.append("ai")
                if "guide" not in effective_skip:
                    try:
                        all_scores.update(fetch_guide_info(city, country, nb, coords, skip=effective_skip))
                    except Exception as e:
                        log.error(f"[Guide] fetch_guide_info failed for {dest}: {e}")
                all_scores.update(seo)

            all_scores["destination_score"] = compute_composite(all_scores)
            all_scores["rank_explanation"]  = generate_rank_explanation(all_scores)
            all_scores["last_updated"]      = datetime.now(timezone.utc).strftime("%Y-%m-%d")

            for col, val in all_scores.items():
                if col in df.columns:
                    df.at[idx, col] = val

            df = rerank(df)
            save_csv(df, csv_path)
            log.info(
                f"✓ {dest} — score: {all_scores.get('destination_score')} "
                f"| rank: {df.at[idx, 'destination_rank']}"
            )
        except Exception as e:
            log.error(f"Failed for {dest}: {e}", exc_info=True)
            continue

    return df


# ─────────────────────────────────────────────
# SINGLE-API TEST MODE
# ─────────────────────────────────────────────

TEST_API_CHOICES = [
    "tripadvisor", "numbeo", "geocode", "geoapify-coworking", "geoapify-places",
    "wikivoyage", "climate", "currency", "country-info", "airport", "seo", "editorial",
    "claude-guide",
]


def test_single_api(api: str, city: str, country: str):
    """
    Run ONE data source for ONE destination and pretty-print the raw result.
    No CSV read/write, no scoring — just the raw fetch, for diagnosing
    field-name/schema issues quickly.
    """
    log.info(f"─── Testing '{api}' for {city}, {country} ───")
    d = {"idx": 0, "city": city, "country": country}

    if api == "tripadvisor":
        result = fetch_tripadvisor_batch([d])

    elif api == "numbeo":
        result = fetch_numbeo_batch([d])

    elif api == "geocode":
        result = geocode_city(city, country)

    elif api == "geoapify-coworking":
        coords = geocode_city(city, country)
        if not coords:
            result = {"error": f"Could not geocode {city}, {country}"}
        else:
            lat, lon = coords
            features = _geoapify_request(lat, lon, "coworking", limit=50)
            result = {
                "coords": coords,
                "coworking_count": len(features) if features is not None else None,
                "raw_feature_count": len(features) if features is not None else None,
                "sample_feature_properties": [
                    f.get("properties") for f in (features or [])[:5]
                ],
            }

    elif api == "geoapify-places":
        coords = geocode_city(city, country)
        if not coords:
            result = {"error": f"Could not geocode {city}, {country}"}
        else:
            lat, lon = coords
            result = {
                "coords": coords,
                "see": fetch_geoapify_places(lat, lon, "see"),
                "do":  fetch_geoapify_places(lat, lon, "do"),
                "eat": fetch_geoapify_places(lat, lon, "eat"),
            }

    elif api == "wikivoyage":
        result = fetch_wikivoyage(city, country)

    elif api == "climate":
        result = fetch_climate(city, country)

    elif api == "currency":
        result = fetch_country_info(city, country)

    elif api == "country-info":
        result = fetch_country_info(city, country)

    elif api == "claude-guide":
        result = fetch_claude_guide_fields(city, country)

    elif api == "airport":
        result = fetch_airport_info(city, country)

    elif api == "seo":
        result = fetch_seo_keyword_data(city, country)

    elif api == "editorial":
        rankings = fetch_editorial_rankings()
        result = {
            "timeout_rank":     get_editorial_rank(city, rankings, "timeout"),
            "cntraveller_rank": get_editorial_rank(city, rankings, "cntraveller"),
            "timeout_list_len":     len(rankings.get("timeout", [])),
            "cntraveller_list_len": len(rankings.get("cntraveller", [])),
        }

    else:
        log.error(f"Unknown --test-api value: {api}")
        sys.exit(1)

    print("\n" + "=" * 60)
    print(f"  RESULT — {api} — {city}, {country}")
    print("=" * 60)
    print(json.dumps(result, indent=2, default=str))
    print("=" * 60)


def main():
    global INTER_CALL_DELAY

    parser = argparse.ArgumentParser(description="Destination rank metric pipeline")
    parser.add_argument("--csv", default="destinations.csv",
                        help="Path to destinations CSV (default: destinations.csv)")
    parser.add_argument("--destinations", nargs="+",
                        help='Specific destinations to run e.g. "Bali Indonesia"')
    parser.add_argument("--skip", nargs="+", default=[],
                        choices=["sentiment", "affordability", "infrastructure", "nomad", "buzz", "guide", "ai"],
                        help="Pillars/sections to skip. 'guide' skips all travel guide metadata. 'ai' skips only the Claude AI narrative fields (getting_around, local_cuisine, tipping_culture, safety_tips).")
    parser.add_argument("--resume", action="store_true",
                        help="Skip destinations that already have a score")
    parser.add_argument("--delay", type=float, default=2.0,
                        help="Delay in seconds between batched actor calls (default: 2)")
    parser.add_argument("--test-api", choices=TEST_API_CHOICES,
                        help="Test ONE data source for ONE destination and print the raw "
                             "result — no CSV read/write, no scoring. Use with "
                             "--destinations \"City Country\" (only the city/country "
                             "values matter; the destination doesn't need to be in the CSV). "
                             "Example: --test-api numbeo --destinations \"Bali Indonesia\"")
    args = parser.parse_args()
    INTER_CALL_DELAY = args.delay

    # ── Single-API test mode: bypass CSV entirely ──
    if args.test_api:
        if not args.destinations:
            log.error('--test-api requires --destinations "City Country"')
            sys.exit(1)
        # Use the first destination given. Accept "City, Country" (comma) or
        # "City Country" (rsplit on last space) — comma handles multi-word
        # countries like "New York, United States".
        dest_str = args.destinations[0]
        if "," in dest_str:
            city, country = [p.strip() for p in dest_str.split(",", 1)]
        else:
            parts = dest_str.rsplit(" ", 1)
            if len(parts) != 2:
                log.error(f'Could not parse "{dest_str}" as "City Country" or "City, Country"')
                sys.exit(1)
            city, country = parts
        test_single_api(args.test_api, city, country)
        return

    df = load_csv(args.csv)
    total = len(df)
    log.info(f"Loaded {total} destinations from {args.csv}")

    if args.destinations:
        mask = df["destination"].str.lower().isin([d.lower() for d in args.destinations])
        targets = df[mask].index.tolist()
        if not targets:
            log.error(f"No matching destinations found for: {args.destinations}")
            sys.exit(1)
    else:
        targets = df.index.tolist()

    if args.resume:
        targets = [i for i in targets if pd.isna(df.at[i, "destination_score"])]
        log.info(f"Resuming — {len(targets)} destinations remaining")

    log.info(f"Running {len(targets)} destination(s) | skipping: {args.skip or 'none'}")
    df = run_pipeline(df, targets, args.skip, args.csv)

    log.info("─── Pipeline complete ───")
    log.info(f"{df['destination_score'].notna().sum()}/{total} destinations scored")
    log.info(f"Results saved to {args.csv}")


if __name__ == "__main__":
    main()

"""
Country Guide Pipeline
======================
Scores countries as travel destinations across 5 pillars and generates
country-level travel guide content.

Key differences from destination_pipeline.py:
  - Input CSV only needs `destination` and `country` (no `city`)
  - Uses COUNTRY_CAPITALS dict to drive all city-specific lookups
  - Wikivoyage: targets COUNTRY-level articles (not city/district pages)
  - TripAdvisor: searches by country name
  - Numbeo: uses capital city for cost-of-living data
  - Claude AI: 6 fields — top_cities, highlights, getting_around,
    local_cuisine, tipping_culture, safety_tips
  - Outputs country_score / country_rank (not destination_score)

Usage:
    python country_pipeline.py
    python country_pipeline.py --countries "Thailand" "Maldives"
    python country_pipeline.py --skip nomad buzz
    python country_pipeline.py --skip ai
    python country_pipeline.py --resume
    python country_pipeline.py --csv my_countries.csv
    python country_pipeline.py --test-api claude-guide --countries "Thailand"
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

ACTORS = {
    "tripadvisor": "maxcopell/tripadvisor",
    "numbeo":      "parseforge/numbeo-scraper",
}

APIFY_TOKEN           = os.environ.get("APIFY_TOKEN", "")
APIFY_BASE            = "https://api.apify.com/v2"
AVIATIONSTACK_API_KEY = os.environ.get("AVIATIONSTACK_API_KEY", "")
AERODATABOX_API_KEY   = os.environ.get("AERODATABOX_API_KEY", "")
AERODATABOX_HOST      = "aerodatabox.p.rapidapi.com"
OPEN_METEO_GEOCODE    = "https://geocoding-api.open-meteo.com/v1/search"
OPEN_METEO_ARCHIVE    = "https://archive-api.open-meteo.com/v1/archive"
FRANKFURTER_BASE      = "https://api.frankfurter.app/latest"
AHREFS_API_KEY        = os.environ.get("AHREFS_API_KEY", "")
AHREFS_BASE           = "https://api.ahrefs.com/v3"
GEOAPIFY_API_KEY      = os.environ.get("GEOAPIFY_API_KEY", "")
GEOAPIFY_PLACES       = "https://api.geoapify.com/v2/places"
ANTHROPIC_API_KEY     = os.environ.get("ANTHROPIC_API_KEY", "")
GEOAPIFY_RADIUS_M     = 8000
INTER_CALL_DELAY      = 2.0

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
# STATIC LOOKUPS
# ─────────────────────────────────────────────

COUNTRY_CAPITALS = {
    "afghanistan":        "Kabul",
    "albania":            "Tirana",
    "argentina":          "Buenos Aires",
    "australia":          "Sydney",
    "austria":            "Vienna",
    "bahamas":            "Nassau",
    "bangladesh":         "Dhaka",
    "belgium":            "Brussels",
    "brazil":             "Rio de Janeiro",
    "cambodia":           "Phnom Penh",
    "canada":             "Toronto",
    "chile":              "Santiago",
    "china":              "Beijing",
    "colombia":           "Bogotá",
    "costa rica":         "San José",
    "croatia":            "Zagreb",
    "cuba":               "Havana",
    "czech republic":     "Prague",
    "denmark":            "Copenhagen",
    "egypt":              "Cairo",
    "ethiopia":           "Addis Ababa",
    "fiji":               "Suva",
    "finland":            "Helsinki",
    "france":             "Paris",
    "georgia":            "Tbilisi",
    "germany":            "Berlin",
    "greece":             "Athens",
    "hong kong":          "Hong Kong",
    "hungary":            "Budapest",
    "india":              "New Delhi",
    "indonesia":          "Bali",
    "ireland":            "Dublin",
    "israel":             "Jerusalem",
    "italy":              "Rome",
    "jamaica":            "Kingston",
    "japan":              "Tokyo",
    "jordan":             "Amman",
    "kenya":              "Nairobi",
    "laos":               "Vientiane",
    "malaysia":           "Kuala Lumpur",
    "maldives":           "Malé",
    "mexico":             "Mexico City",
    "morocco":            "Marrakech",
    "myanmar":            "Yangon",
    "nepal":              "Kathmandu",
    "netherlands":        "Amsterdam",
    "new zealand":        "Auckland",
    "nigeria":            "Lagos",
    "north macedonia":    "Skopje",
    "norway":             "Oslo",
    "pakistan":           "Islamabad",
    "peru":               "Lima",
    "philippines":        "Manila",
    "poland":             "Warsaw",
    "portugal":           "Lisbon",
    "qatar":              "Doha",
    "russia":             "Moscow",
    "saudi arabia":       "Riyadh",
    "serbia":             "Belgrade",
    "singapore":          "Singapore",
    "south africa":       "Cape Town",
    "south korea":        "Seoul",
    "spain":              "Barcelona",
    "sri lanka":          "Colombo",
    "sweden":             "Stockholm",
    "switzerland":        "Zurich",
    "taiwan":             "Taipei",
    "tanzania":           "Dar es Salaam",
    "thailand":           "Bangkok",
    "turkey":             "Istanbul",
    "uae":                "Dubai",
    "united arab emirates": "Dubai",
    "uk":                 "London",
    "united kingdom":     "London",
    "usa":                "New York",
    "united states":      "New York",
    "vietnam":            "Hanoi",
}

VISA_ON_ARRIVAL = {
    "thailand", "indonesia", "malaysia", "vietnam", "philippines",
    "cambodia", "maldives", "sri lanka", "jordan", "georgia",
    "kenya", "ethiopia", "tanzania", "albania", "north macedonia",
    "serbia", "turkey", "mexico", "colombia", "peru", "brazil",
}

VISA_FREE_OR_EVISA_COUNTRIES = {
    "uk", "united kingdom", "france", "germany", "italy", "spain", "portugal",
    "japan", "south korea", "singapore", "usa", "united states", "canada",
    "australia", "new zealand", "netherlands", "switzerland",
}

COUNTRY_INFO_STATIC = {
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
    "uae":                  {"currency": "AED", "language": "Arabic"},
    "united arab emirates": {"currency": "AED", "language": "Arabic"},
    "saudi arabia":         {"currency": "SAR", "language": "Arabic"},
    "qatar":                {"currency": "QAR", "language": "Arabic"},
    "jordan":               {"currency": "JOD", "language": "Arabic"},
    "turkey":               {"currency": "TRY", "language": "Turkish"},
    "israel":               {"currency": "ILS", "language": "Hebrew"},
    "georgia":              {"currency": "GEL", "language": "Georgian"},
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
    "kenya":                {"currency": "KES", "language": "Swahili"},
    "ethiopia":             {"currency": "ETB", "language": "Amharic"},
    "tanzania":             {"currency": "TZS", "language": "Swahili"},
    "morocco":              {"currency": "MAD", "language": "Arabic"},
    "egypt":                {"currency": "EGP", "language": "Arabic"},
    "south africa":         {"currency": "ZAR", "language": "Zulu"},
    "nigeria":              {"currency": "NGN", "language": "English"},
}

POWER_PLUG_TYPES = {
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
    "uae": "Type G (220V)",
    "united arab emirates": "Type G (220V)",
    "saudi arabia": "Type A/B/G (127V/220V)",
    "qatar": "Type D/G (240V)",
    "jordan": "Type B/C/D/F/G/J (230V)",
    "turkey": "Type C/F (230V)",
    "israel": "Type C/H/M (230V)",
    "georgia": "Type C/F (220V)",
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
    "jamaica": "Type A/B (110V)",
    "bahamas": "Type A/B (120V)",
    "kenya": "Type G (240V)",
    "ethiopia": "Type C/E/F/L (220V)",
    "tanzania": "Type D/G (230V)",
    "morocco": "Type C/E (220V)",
    "egypt": "Type C/F (220V)",
    "south africa": "Type C/D/M/N (230V)",
    "nigeria": "Type D/G (230V)",
}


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
    """Async Apify run — no 300s sync limit. Start → poll → fetch dataset."""
    if not APIFY_TOKEN:
        log.warning("No APIFY_TOKEN — skipping Apify call")
        return None

    actor_id   = ACTORS[actor_key]
    actor_slug = actor_id.replace("/", "~")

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
            log.warning(f"Apify [{actor_id}] no runId in response")
            return None
        log.info(f"Apify [{actor_id}] run started: {run_id}")
    except Exception as e:
        log.warning(f"Apify [{actor_id}] start error: {e}")
        return None

    deadline   = time.time() + max(timeout, 600)
    poll_delay = 10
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
                    dataset_id = poll_r.json()["data"].get("defaultDatasetId", dataset_id)
                    break
                if status in ("FAILED", "ABORTED", "TIMED-OUT"):
                    log.warning(f"Apify [{actor_id}] run ended: {status}")
                    return None
        except Exception as e:
            log.warning(f"Apify [{actor_id}] poll error: {e}")
        time.sleep(poll_delay)
        poll_delay = min(poll_delay * 1.5, 60)
    else:
        log.warning(f"Apify [{actor_id}] run did not complete within {timeout}s")
        return None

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
    if max_val == min_val:
        return 50.0
    score = (value - min_val) / (max_val - min_val) * 100
    score = max(0.0, min(100.0, score))
    return round(100 - score if invert else score, 2)


def log_scale(value: float, cap: float = 10_000_000) -> float:
    if value <= 0:
        return 0.0
    return np.log1p(min(value, cap)) / np.log1p(cap) * 100


def _first_present(d: dict, *keys: str):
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
# BATCHED FETCHES
# ─────────────────────────────────────────────

def fetch_tripadvisor_batch(countries: list) -> dict:
    """
    ONE batched TripAdvisor run (attractions only) for all countries.
    Sentiment derived from attraction avg rating + total review volume.
    Infrastructure: attraction count + avg rating. Half the Apify cost vs two runs.
    """
    log.info(f"[TripAdvisor] Batched attractions run for {len(countries)} country/countries")
    result = {
        d["idx"]: {
            "geo_rating": None, "geo_reviews": None,
            "attraction_count": None, "attraction_avg_rating": None,
        }
        for d in countries
    }

    def search_url(name: str) -> dict:
        return {"url": f"https://www.tripadvisor.com/Search?q={requests.utils.quote(name)}"}

    attr_items = apify_run(
        "tripadvisor",
        {"startUrls": [search_url(d["country"]) for d in countries],
         "contentType": "attractions", "maxItemsPerQuery": 50, "language": "en"},
        timeout=max(300, 90 * len(countries)),
    ) or []

    for d in countries:
        matches = match_items(attr_items, d["country"])
        if matches:
            ratings       = [m.get("rating") for m in matches if m.get("rating")]
            avg_rating    = round(sum(ratings) / len(ratings), 2) if ratings else None
            total_reviews = sum(m.get("numberOfReviews") or 0 for m in matches)

            result[d["idx"]]["attraction_count"]     = len(matches)
            result[d["idx"]]["attraction_avg_rating"] = avg_rating
            result[d["idx"]]["geo_rating"]           = avg_rating
            result[d["idx"]]["geo_reviews"]          = total_reviews or None

    return result


def _fetch_numbeo_rankings() -> dict:
    """Scrape Numbeo's rankings page once — returns {city_lower: {col_index, ...}}."""
    url = "https://www.numbeo.com/cost-of-living/rankings.jsp"
    log.info(f"[Numbeo] Fetching rankings page: {url}")
    r = safe_get(url)
    if not r:
        log.warning("[Numbeo] Could not load rankings page")
        return {}

    soup  = BeautifulSoup(r.text, "html.parser")
    table = soup.find("table", {"id": "t2"})
    if not table:
        for t in soup.find_all("table"):
            if "Cost of Living Index" in t.get_text():
                table = t
                break
    if not table:
        log.warning("[Numbeo] Rankings page: no data table found")
        return {}

    headers       = [th.get_text(strip=True).lower() for th in table.find_all("th")]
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
        city_key = tds[city_col].get_text(strip=True).split(",")[0].strip().lower()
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
    """Teleport API fallback — converts 0–10 cost score to approximate Numbeo col_index."""
    if not city or city.lower() == "nan":
        return {}
    slug = city.lower().replace(" ", "-")
    try:
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        r = requests.get(
            f"https://api.teleport.org/api/urban_areas/slug:{slug}/scores/",
            headers=HEADERS, timeout=20, verify=False,
        )
        if r.status_code != 200:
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


def fetch_numbeo_batch(countries: list) -> dict:
    """
    1. Scrape Numbeo rankings page once → covers most capitals in one request.
    2. Teleport API fallback for any capital not in rankings.
    3. Accept None if both fail.
    """
    result = {
        d["idx"]: {"col_index": None, "restaurant_index": None,
                   "local_purchasing": None, "internet_speed_mbps": None}
        for d in countries
    }

    rankings = _fetch_numbeo_rankings()

    for d in countries:
        city_key = d["capital"].lower()
        if city_key in rankings:
            result[d["idx"]].update(rankings[city_key])
            log.info(f"[Numbeo] {d['capital']}: {rankings[city_key]}")

    missing = [d for d in countries if result[d["idx"]]["col_index"] is None]
    if missing:
        log.info(f"[Numbeo] {len(missing)} capital(s) not in rankings — trying Teleport API")
        for d in missing:
            data = _fetch_teleport_cost(d["capital"])
            if data:
                result[d["idx"]].update(data)
            else:
                log.warning(f"[Numbeo] {d['capital']}: no affordability data — will score without it")
            time.sleep(random.uniform(0.5, 1))

    return result


def fetch_editorial_rankings() -> dict:
    log.info("[Buzz] Fetching editorial rankings (Time Out + Condé Nast) — once")
    rankings = {"timeout": [], "cntraveller": []}

    r = safe_get("https://www.timeout.com/things-to-do/best-cities-in-the-world")
    if r:
        soup = BeautifulSoup(r.text, "html.parser")
        rankings["timeout"] = [t.get_text(strip=True) for t in soup.find_all(["h2", "h3", "li"])]

    r = safe_get("https://www.cntraveller.com/gallery/best-cities-in-the-world")
    if r:
        soup = BeautifulSoup(r.text, "html.parser")
        rankings["cntraveller"] = [t.get_text(strip=True) for t in soup.find_all(["h2", "h3", "li", "figcaption"])]

    return rankings


def get_editorial_rank(name: str, rankings: dict, key: str) -> Optional[int]:
    for i, text in enumerate(rankings.get(key, [])):
        if name.lower() in text.lower():
            return i + 1
    return None


# ─────────────────────────────────────────────
# PILLAR SCORING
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


def score_nomad(country: str, nb: dict, coworking_count: Optional[int]) -> dict:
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
        log.warning(f"[Nomad] {country}: no wifi or coworking data — nomad_friendliness_score left blank")

    return result


def score_buzz(country: str, capital: str, rankings: dict, seo: dict) -> dict:
    # Check editorial lists for both capital city and country name
    result = {
        "timeout_rank": (
            get_editorial_rank(capital, rankings, "timeout") or
            get_editorial_rank(country, rankings, "timeout")
        ),
        "cntraveller_rank": (
            get_editorial_rank(capital, rankings, "cntraveller") or
            get_editorial_rank(country, rankings, "cntraveller")
        ),
        "buzz_score": None,
    }

    editorial_scores = []
    for rank_val in [result["timeout_rank"], result["cntraveller_rank"]]:
        editorial_scores.append(normalise(rank_val, 1, 100, invert=True) if rank_val else 20.0)
    editorial = round(sum(editorial_scores) / len(editorial_scores), 2)

    search_volume = (seo or {}).get("seo_search_volume")
    social_score  = log_scale(search_volume, cap=100_000) if search_volume else 20.0

    result["buzz_score"] = round(editorial * 0.5 + social_score * 0.5, 2)
    return result


# ─────────────────────────────────────────────
# COUNTRY GUIDE FIELDS (display-only, not scored)
# ─────────────────────────────────────────────

MONTH_NAMES    = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
WIKIVOYAGE_SUMMARY_URL = "https://en.wikivoyage.org/api/rest_v1/page/summary"
WIKIVOYAGE_API         = "https://en.wikivoyage.org/w/api.php"


def geocode_city(city: str, country: str) -> Optional[tuple]:
    """
    Get (lat, lon) via Open-Meteo geocoding.
    Checks up to 5 results and picks the one whose country name matches,
    to avoid city-name collisions (e.g. 'Bali' returning a village in India).
    """
    r = safe_get(f"{OPEN_METEO_GEOCODE}?name={requests.utils.quote(city)}&count=5")
    if not r:
        return None
    results = r.json().get("results", [])
    for res in results:
        if res.get("country", "").lower() == country.lower():
            return res["latitude"], res["longitude"]
    return (results[0]["latitude"], results[0]["longitude"]) if results else None


def fetch_climate(country: str, capital: str) -> dict:
    """Climate data based on the capital city's coordinates."""
    log.info(f"[Climate] {capital}, {country} (capital)")
    result = {"avg_temp_c": None, "total_rainfall_mm": None, "best_months_to_visit": None}

    coords = geocode_city(capital, country)
    if not coords:
        log.warning(f"[Climate] Could not geocode {capital}, {country}")
        return result
    lat, lon = coords

    end   = datetime.now(timezone.utc).date() - pd.Timedelta(days=7)
    start = end - pd.Timedelta(days=365)
    url   = (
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

    result["avg_temp_c"]        = round(df["temp"].mean(), 1)
    result["total_rainfall_mm"] = round(df["rain"].sum(), 0)

    df["month"] = df["date"].dt.month
    monthly = df.groupby("month").agg(temp=("temp", "mean"), rain=("rain", "sum"))
    rain_median = monthly["rain"].median()
    best = monthly[
        (monthly["temp"] >= 18) & (monthly["temp"] <= 28) & (monthly["rain"] <= rain_median)
    ].index.tolist()
    if best:
        result["best_months_to_visit"] = ", ".join(MONTH_NAMES[m - 1] for m in sorted(best))

    return result


def fetch_country_info(country: str, capital: str) -> dict:
    """Currency, language (static dict), timezone (Open-Meteo geocoding)."""
    log.info(f"[Country] {country}")
    result = {"currency_code": None, "exchange_rate_usd": None, "language": None, "timezone": None}

    info          = COUNTRY_INFO_STATIC.get(country.lower(), {})
    currency_code = info.get("currency")
    result["currency_code"] = currency_code
    result["language"]      = info.get("language")

    try:
        r = safe_get(f"{OPEN_METEO_GEOCODE}?name={requests.utils.quote(capital)}&count=5")
        if r:
            for res in r.json().get("results", []):
                if res.get("country", "").lower() == country.lower():
                    result["timezone"] = res.get("timezone")
                    break
    except Exception as e:
        log.warning(f"[Country] Timezone lookup failed for {capital}: {e}")

    if not currency_code:
        log.warning(f"[Country] No currency entry for '{country}' in COUNTRY_INFO_STATIC")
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


def get_visa_status(country: str) -> str:
    c = country.lower()
    if c in VISA_ON_ARRIVAL:
        return "Visa on arrival / e-visa for many nationalities"
    if c in VISA_FREE_OR_EVISA_COUNTRIES:
        return "Visa-free or e-visa for most Western passports"
    return "Varies by nationality — check requirements"


def compute_budget_breakdown(nb: dict) -> dict:
    result = {"daily_budget_backpacker": None, "daily_budget_midrange": None, "daily_budget_luxury": None}
    col_index = (nb or {}).get("col_index")
    if not col_index:
        return result
    scale = col_index / 100
    result["daily_budget_backpacker"] = round(70  * scale, 0)
    result["daily_budget_midrange"]   = round(150 * scale, 0)
    result["daily_budget_luxury"]     = round(400 * scale, 0)
    return result


def fetch_main_airport(country: str, capital: str) -> dict:
    """Main international airport for the capital — AviationStack primary, AeroDataBox fallback."""
    log.info(f"[Airport] {capital}, {country}")
    result = {"main_airport_name": None, "main_airport_iata": None}

    if AVIATIONSTACK_API_KEY:
        try:
            r = requests.get(
                "http://api.aviationstack.com/v1/airports",
                params={"access_key": AVIATIONSTACK_API_KEY, "search": capital},
                timeout=20,
            )
            if r.status_code == 200:
                data = r.json().get("data", [])
                if data:
                    result["main_airport_name"] = data[0].get("airport_name")
                    result["main_airport_iata"] = data[0].get("iata_code")
                    return result
            else:
                log.warning(f"AviationStack {r.status_code}: {r.text[:150]}")
        except Exception as e:
            log.warning(f"AviationStack error: {e}")

    if AERODATABOX_API_KEY:
        try:
            r = requests.get(
                f"https://{AERODATABOX_HOST}/airports/search/term",
                params={"q": capital, "limit": 1},
                headers={"X-RapidAPI-Key": AERODATABOX_API_KEY, "X-RapidAPI-Host": AERODATABOX_HOST},
                timeout=20,
            )
            if r.status_code == 200:
                items = r.json()
                if items:
                    result["main_airport_name"] = items[0].get("name")
                    result["main_airport_iata"] = items[0].get("iata")
            else:
                log.warning(f"AeroDataBox {r.status_code}: {r.text[:150]}")
        except Exception as e:
            log.warning(f"AeroDataBox error: {e}")

    if not AVIATIONSTACK_API_KEY and not AERODATABOX_API_KEY:
        log.warning("No airport API key set — skipping airport lookup")

    return result


def fetch_wikivoyage_country(country: str) -> dict:
    """
    Fetch the country-level Wikivoyage article.
    Unlike destination_pipeline, this SEEKS country-level pages (not city pages).
    Excludes district sub-pages (titles containing '/').
    """
    log.info(f"[Wikivoyage] {country} (country article)")
    result = {"wikivoyage_title": None, "wikivoyage_summary": None, "wikivoyage_url": None}

    def try_summary(title: str) -> Optional[dict]:
        try:
            r = requests.get(
                f"{WIKIVOYAGE_SUMMARY_URL}/{requests.utils.quote(title)}",
                headers=HEADERS, timeout=15,
            )
            if r.status_code == 200:
                data = r.json()
                resolved = data.get("title", title)
                if (
                    data.get("extract")
                    and data.get("type") != "disambiguation"
                    and "/" not in resolved
                ):
                    return data
        except Exception as e:
            log.warning(f"[Wikivoyage] error for '{title}': {e}")
        return None

    for candidate in [country, f"{country} (country)"]:
        data = try_summary(candidate)
        if data:
            result["wikivoyage_title"]   = data.get("title")
            result["wikivoyage_summary"] = data.get("extract")
            result["wikivoyage_url"]     = (data.get("content_urls") or {}).get("desktop", {}).get("page")
            return result

    # MediaWiki search fallback
    try:
        r = requests.get(
            WIKIVOYAGE_API,
            params={"action": "query", "list": "search", "srsearch": country,
                    "srnamespace": 0, "srlimit": 5, "format": "json", "formatversion": "2"},
            headers=HEADERS, timeout=15,
        )
        if r.status_code == 200:
            for hit in r.json().get("query", {}).get("search", []):
                title = hit.get("title", "")
                if "/" in title:
                    continue
                data = try_summary(title)
                if data:
                    result["wikivoyage_title"]   = data.get("title")
                    result["wikivoyage_summary"] = data.get("extract")
                    result["wikivoyage_url"]     = (data.get("content_urls") or {}).get("desktop", {}).get("page")
                    return result
    except Exception as e:
        log.warning(f"[Wikivoyage] search error for '{country}': {e}")

    log.warning(f"[Wikivoyage] No country-level article found for {country}")
    return result


def fetch_seo_keyword_data(country: str) -> dict:
    """Ahrefs SEO data for '{country} travel'."""
    log.info(f"[SEO] {country}")
    result = {"seo_search_volume": None, "seo_keyword_difficulty": None,
              "seo_cpc": None, "seo_top_related_query": None}

    if not AHREFS_API_KEY:
        log.warning("[SEO] No AHREFS_API_KEY — skipping")
        return result

    primary  = f"{country} travel"
    keywords = [primary, f"visit {country}", f"things to do in {country}"]
    try:
        r = requests.get(
            f"{AHREFS_BASE}/keywords-explorer/overview",
            headers={"Authorization": f"Bearer {AHREFS_API_KEY}", "Accept": "application/json"},
            params={"country": "us", "keywords": ",".join(keywords),
                    "select": "keyword,volume,difficulty,cpc"},
            timeout=30,
        )
        if r.status_code == 200:
            rows = r.json().get("keywords", [])
            if rows:
                row = next((k for k in rows if k.get("keyword", "").lower() == primary.lower()), rows[0])
                result["seo_search_volume"]     = row.get("volume")
                result["seo_keyword_difficulty"] = row.get("difficulty")
                result["seo_cpc"]               = row.get("cpc")
                result["seo_top_related_query"] = max(rows, key=lambda k: k.get("volume") or 0).get("keyword")
        elif r.status_code == 401:
            log.warning("[SEO] Ahrefs 401 — check AHREFS_API_KEY")
        else:
            log.warning(f"[SEO] Ahrefs {r.status_code}: {r.text[:200]}")
    except Exception as e:
        log.warning(f"[SEO] error for {country}: {e}")

    return result


def fetch_geoapify_coworking_count(lat: float, lon: float, limit: int = 50) -> Optional[int]:
    if not GEOAPIFY_API_KEY:
        return None
    try:
        r = requests.get(
            GEOAPIFY_PLACES,
            params={
                "categories": "office.coworking",
                "filter": f"circle:{lon},{lat},{GEOAPIFY_RADIUS_M}",
                "bias": f"proximity:{lon},{lat}",
                "limit": limit,
                "apiKey": GEOAPIFY_API_KEY,
            },
            timeout=20,
        )
        if r.status_code == 200:
            return len(r.json().get("features", []))
        log.warning(f"[Geoapify] coworking {r.status_code}: {r.text[:150]}")
    except Exception as e:
        log.warning(f"[Geoapify] error: {e}")
    return None


def fetch_claude_country_fields(country: str, capital: str) -> dict:
    """
    Six narrative country-guide fields in one Claude API call.
    Uses claude-haiku for speed and cost efficiency.
    """
    result = {
        "top_cities":     None,
        "highlights":     None,
        "getting_around": None,
        "local_cuisine":  None,
        "tipping_culture": None,
        "safety_tips":    None,
    }

    if not ANTHROPIC_API_KEY:
        log.warning("[Claude] No ANTHROPIC_API_KEY — skipping AI guide fields")
        return result

    log.info(f"[Claude] Generating country guide fields for {country}")
    prompt = (
        f"You are a travel guide expert. For the country {country} (capital: {capital}), "
        f"provide a JSON object with exactly these 6 fields:\n"
        f"- \"top_cities\": top 4-5 cities or regions to visit, each followed by a colon "
        f"and a one-line description (e.g. \"Bangkok: vibrant capital with temples and street food\")\n"
        f"- \"highlights\": top 3-4 must-do experiences or attractions in the country, "
        f"as a comma-separated list each with a brief description\n"
        f"- \"getting_around\": 2-3 sentences on how travellers move around the country "
        f"(domestic flights, trains, buses, ferries, etc.)\n"
        f"- \"local_cuisine\": 2-3 signature national dishes or drinks with a brief description\n"
        f"- \"tipping_culture\": 1-2 sentences on local tipping norms and expectations\n"
        f"- \"safety_tips\": 1-2 sentences on general safety level and the key precaution "
        f"for travellers\n\n"
        f"Respond with ONLY valid JSON — no markdown, no code fences, no explanation."
    )

    raw = ""
    try:
        client  = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
        message = client.messages.create(
            model="claude-haiku-4-5-20251001",
            max_tokens=768,
            messages=[{"role": "user", "content": prompt}],
        )
        raw   = message.content[0].text.strip()
        clean = re.sub(r"^```(?:json)?\s*", "", raw)
        clean = re.sub(r"\s*```$", "", clean).strip()
        parsed = json.loads(clean)
        for key in result:
            if key in parsed and isinstance(parsed[key], str):
                result[key] = parsed[key].strip()
    except json.JSONDecodeError as e:
        log.warning(f"[Claude] JSON parse error for {country}: {e} — raw: {raw[:200]}")
    except Exception as e:
        log.warning(f"[Claude] API error for {country}: {e}")

    return result


def fetch_country_guide(
    country: str, capital: str, nb: dict,
    coords: Optional[tuple], skip: Optional[list] = None
) -> dict:
    """Bundle all non-scored country guide fields."""
    skip = skip or []
    guide = {}
    guide["capital_city"] = capital
    guide.update(fetch_climate(country, capital))
    time.sleep(random.uniform(1, 2))
    guide.update(fetch_country_info(country, capital))
    guide["visa_status"]    = get_visa_status(country)
    guide["power_plug_type"] = POWER_PLUG_TYPES.get(country.lower())
    guide.update(compute_budget_breakdown(nb))
    time.sleep(random.uniform(1, 2))
    guide.update(fetch_main_airport(country, capital))
    time.sleep(random.uniform(1, 2))
    guide.update(fetch_wikivoyage_country(country))
    if "ai" not in skip:
        time.sleep(random.uniform(0.5, 1))
        guide.update(fetch_claude_country_fields(country, capital))
    return guide


# ─────────────────────────────────────────────
# COMPOSITE SCORE + RANK EXPLANATION
# ─────────────────────────────────────────────

def compute_composite(scores: dict) -> Optional[float]:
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
    return round(sum(WEIGHTS[k] * v for k, v in available.items()) / total_weight, 2)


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

    ranked     = sorted(available.items(), key=lambda kv: kv[1], reverse=True)
    strengths  = [k for k, v in ranked if v >= HIGH_THRESHOLD][:2]
    weaknesses = [k for k, v in ranked if v <= LOW_THRESHOLD][-2:]

    def join_phrases(keys, phrase_map):
        phrases = [phrase_map[k] for k in keys]
        if len(phrases) == 1:
            return phrases[0]
        if len(phrases) == 2:
            return f"{phrases[0]} and {phrases[1]}"
        return ", ".join(phrases[:-1]) + f", and {phrases[-1]}"

    if strengths:
        s = join_phrases(strengths, HIGH_PHRASES)
        s = s[0].upper() + s[1:]
        if weaknesses:
            return f"{s}, but {join_phrases(weaknesses, LOW_PHRASES)}."
        return f"{s}."

    if weaknesses:
        w = join_phrases(weaknesses, LOW_PHRASES)
        return f"{w[0].upper()}{w[1:]}."

    top_pillar, top_score       = ranked[0]
    bottom_pillar, bottom_score = ranked[-1]
    if top_pillar == bottom_pillar or top_score == bottom_score:
        return f"Balanced across the board (around {top_score})."
    return (
        f"Balanced across the board, with relatively higher "
        f"{PILLAR_LABELS[top_pillar]} ({top_score}) and "
        f"relatively lower {PILLAR_LABELS[bottom_pillar]} ({bottom_score})."
    )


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
    # Country guide fields (display-only)
    "capital_city",
    "avg_temp_c", "total_rainfall_mm", "best_months_to_visit",
    "currency_code", "exchange_rate_usd", "language", "timezone",
    "visa_status", "power_plug_type",
    "daily_budget_backpacker", "daily_budget_midrange", "daily_budget_luxury",
    "main_airport_name", "main_airport_iata",
    "wikivoyage_title", "wikivoyage_summary", "wikivoyage_url",
    # SEO
    "seo_search_volume", "seo_keyword_difficulty", "seo_cpc", "seo_top_related_query",
    # Claude AI narrative fields
    "top_cities", "highlights", "getting_around", "local_cuisine", "tipping_culture", "safety_tips",
    # Final
    "country_score", "country_rank", "rank_explanation", "last_updated",
]

STRING_COLUMNS = [
    "capital_city", "last_updated", "rank_explanation",
    "best_months_to_visit", "currency_code", "language", "timezone",
    "visa_status", "power_plug_type",
    "main_airport_name", "main_airport_iata",
    "wikivoyage_title", "wikivoyage_summary", "wikivoyage_url",
    "seo_top_related_query",
    "top_cities", "highlights", "getting_around", "local_cuisine", "tipping_culture", "safety_tips",
]


def load_csv(csv_path: str) -> pd.DataFrame:
    if not os.path.exists(csv_path):
        log.error(f"CSV not found: {csv_path}")
        sys.exit(1)
    try:
        df = pd.read_csv(csv_path, encoding="utf-8-sig", on_bad_lines="skip")
    except UnicodeDecodeError:
        df = pd.read_csv(csv_path, encoding="latin-1", on_bad_lines="skip")
    for col in ["destination", "country"]:
        if col not in df.columns:
            log.error(f"CSV missing required column: '{col}'")
            sys.exit(1)
    for col in SCORE_COLUMNS:
        if col not in df.columns:
            df[col] = None
    for col in STRING_COLUMNS:
        if col in df.columns:
            df[col] = df[col].astype(object)
    return df


def save_csv(df: pd.DataFrame, csv_path: str):
    df.to_csv(csv_path, index=False)
    log.info(f"Saved → {csv_path}")


def rerank(df: pd.DataFrame) -> pd.DataFrame:
    scored = df["country_score"].notna()
    df.loc[scored, "country_rank"] = (
        df.loc[scored, "country_score"]
        .rank(ascending=False, method="min")
        .astype("Int64")
    )
    return df


# ─────────────────────────────────────────────
# MAIN PIPELINE
# ─────────────────────────────────────────────

def run_pipeline(
    df: pd.DataFrame, targets: list, skip: list,
    csv_path: str, per_destination: bool = False
) -> pd.DataFrame:
    countries = []
    for idx in targets:
        country = str(df.at[idx, "country"]).strip()
        capital = COUNTRY_CAPITALS.get(country.lower())
        if not capital:
            log.warning(
                f"[Pipeline] No capital for '{country}' in COUNTRY_CAPITALS — "
                f"using country name as fallback. Add it to COUNTRY_CAPITALS for better results."
            )
            capital = country
        countries.append({
            "idx": idx,
            "destination": df.at[idx, "destination"],
            "country": country,
            "capital": capital,
        })

    if not countries:
        log.info("Nothing to do.")
        return df

    needs_ta    = not ("sentiment" in skip and "infrastructure" in skip)
    needs_nb    = not ("affordability" in skip and "nomad" in skip and "guide" in skip)
    needs_buzz  = "buzz" not in skip

    if "nomad" not in skip and not GEOAPIFY_API_KEY:
        log.warning("[Nomad] GEOAPIFY_API_KEY not set — nomad_coworking_count will be None")

    if per_destination:
        ta_data, nb_data = {}, {}
        editorial = fetch_editorial_rankings() if needs_buzz else {}
        for d in countries:
            log.info(f"── Fetching {d['destination']} ──")
            if needs_ta:
                ta_data.update(fetch_tripadvisor_batch([d]))
                time.sleep(INTER_CALL_DELAY)
            if needs_nb:
                nb_data.update(fetch_numbeo_batch([d]))
                time.sleep(INTER_CALL_DELAY)
    else:
        ta_data   = fetch_tripadvisor_batch(countries) if needs_ta else {}
        if needs_ta:
            time.sleep(INTER_CALL_DELAY)
        nb_data   = fetch_numbeo_batch(countries) if needs_nb else {}
        if needs_nb:
            time.sleep(INTER_CALL_DELAY)
        editorial = fetch_editorial_rankings() if needs_buzz else {}

    for d in countries:
        idx, dest, country, capital = d["idx"], d["destination"], d["country"], d["capital"]
        log.info(f"─── Scoring {dest} (capital: {capital}) ───")

        ta = ta_data.get(idx, {})
        nb = nb_data.get(idx, {})
        all_scores = {}

        try:
            coords = None
            if ("nomad" not in skip) or ("guide" not in skip):
                coords = geocode_city(capital, country)
                if not coords:
                    log.warning(f"[Geocode] Could not geocode {capital}, {country}")

            if "sentiment" not in skip:
                all_scores.update(score_sentiment(ta))
            if "affordability" not in skip:
                all_scores.update(score_affordability(nb))
            if "infrastructure" not in skip:
                all_scores.update(score_infrastructure(ta))
            if "nomad" not in skip:
                coworking_count = fetch_geoapify_coworking_count(*coords) if coords else None
                all_scores.update(score_nomad(country, nb, coworking_count))

            seo = {}
            if needs_buzz or "guide" not in skip:
                seo = fetch_seo_keyword_data(country)

            if "buzz" not in skip:
                all_scores.update(score_buzz(country, capital, editorial, seo))
            if "guide" not in skip:
                all_scores.update(fetch_country_guide(country, capital, nb, coords, skip=skip))
                all_scores.update(seo)

            all_scores["country_score"]    = compute_composite(all_scores)
            all_scores["rank_explanation"] = generate_rank_explanation(all_scores)
            all_scores["last_updated"]     = datetime.now(timezone.utc).strftime("%Y-%m-%d")

            for col, val in all_scores.items():
                if col in df.columns:
                    df.at[idx, col] = val

            df = rerank(df)
            save_csv(df, csv_path)
            log.info(
                f"✓ {dest} — score: {all_scores.get('country_score')} "
                f"| rank: {df.at[idx, 'country_rank']}"
            )
        except Exception as e:
            log.error(f"Failed for {dest}: {e}")
            continue

    return df


# ─────────────────────────────────────────────
# SINGLE-API TEST MODE
# ─────────────────────────────────────────────

TEST_API_CHOICES = [
    "tripadvisor", "numbeo", "geocode", "wikivoyage",
    "climate", "country-info", "airport", "seo", "editorial", "claude-guide",
]


def test_single_api(api: str, country: str):
    capital = COUNTRY_CAPITALS.get(country.lower(), country)
    log.info(f"─── Testing '{api}' for {country} (capital: {capital}) ───")
    d = {"idx": 0, "country": country, "capital": capital}

    if api == "tripadvisor":
        result = fetch_tripadvisor_batch([d])
    elif api == "numbeo":
        result = fetch_numbeo_batch([d])
    elif api == "geocode":
        result = geocode_city(capital, country)
    elif api == "wikivoyage":
        result = fetch_wikivoyage_country(country)
    elif api == "climate":
        result = fetch_climate(country, capital)
    elif api == "country-info":
        result = fetch_country_info(country, capital)
    elif api == "airport":
        result = fetch_main_airport(country, capital)
    elif api == "seo":
        result = fetch_seo_keyword_data(country)
    elif api == "editorial":
        rankings = fetch_editorial_rankings()
        result   = {
            "timeout_rank": (
                get_editorial_rank(capital, rankings, "timeout") or
                get_editorial_rank(country, rankings, "timeout")
            ),
            "cntraveller_rank": (
                get_editorial_rank(capital, rankings, "cntraveller") or
                get_editorial_rank(country, rankings, "cntraveller")
            ),
        }
    elif api == "claude-guide":
        result = fetch_claude_country_fields(country, capital)
    else:
        log.error(f"Unknown --test-api value: {api}")
        sys.exit(1)

    print("\n" + "=" * 60)
    print(f"  RESULT — {api} — {country} (capital: {capital})")
    print("=" * 60)
    print(json.dumps(result, indent=2, default=str))
    print("=" * 60)


def main():
    global INTER_CALL_DELAY

    parser = argparse.ArgumentParser(description="Country travel guide pipeline")
    parser.add_argument("--csv", default="countries.csv",
                        help="Path to countries CSV (default: countries.csv)")
    parser.add_argument("--countries", nargs="+",
                        help='Countries to run e.g. "Thailand" "Maldives"')
    parser.add_argument("--skip", nargs="+", default=[],
                        choices=["sentiment", "affordability", "infrastructure",
                                 "nomad", "buzz", "guide", "ai"],
                        help="Sections to skip. 'ai' skips only Claude AI narrative fields.")
    parser.add_argument("--resume", action="store_true",
                        help="Skip countries that already have a score")
    parser.add_argument("--delay", type=float, default=2.0,
                        help="Delay between actor calls in seconds (default: 2)")
    parser.add_argument("--per-destination", action="store_true",
                        help="One actor call per country instead of batching all")
    parser.add_argument("--test-api", choices=TEST_API_CHOICES,
                        help="Test one data source for one country. "
                             "Use with --countries \"CountryName\".")
    args = parser.parse_args()
    INTER_CALL_DELAY = args.delay

    if args.test_api:
        if not args.countries:
            log.error('--test-api requires --countries "CountryName"')
            sys.exit(1)
        test_single_api(args.test_api, args.countries[0].strip())
        return

    df    = load_csv(args.csv)
    total = len(df)
    log.info(f"Loaded {total} countries from {args.csv}")

    if args.countries:
        mask    = df["country"].str.lower().isin([c.lower() for c in args.countries])
        targets = df[mask].index.tolist()
        if not targets:
            log.error(f"No matching countries found for: {args.countries}")
            sys.exit(1)
    else:
        targets = df.index.tolist()

    if args.resume:
        targets = [i for i in targets if pd.isna(df.at[i, "country_score"])]
        log.info(f"Resuming — {len(targets)} countries remaining")

    log.info(f"Running {len(targets)} country/countries | skipping: {args.skip or 'none'}")
    df = run_pipeline(df, targets, args.skip, args.csv, per_destination=args.per_destination)
    log.info("─── Pipeline complete ───")
    log.info(f"{df['country_score'].notna().sum()}/{total} countries scored")
    log.info(f"Results saved to {args.csv}")


if __name__ == "__main__":
    main()

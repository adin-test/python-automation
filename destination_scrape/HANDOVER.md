# Destination Rank Metric Pipeline — Handover

## Overview

This pipeline scores travel destinations (city/country pairs) for the destination
pages on the platform. It produces:

- A weighted **composite score (0–100)** and **rank** per destination
- A rule-based **explanation** of why each destination ranked where it did
- A set of **travel guide fields** for display on the destination page — these are
  not part of the score (see Travel Guide Fields below)

Output is written directly back to `destinations.csv`, one row per destination,
re-saved after every destination so a crash mid-run loses no progress.

---

## Files

| File | Purpose |
|---|---|
| `destination_pipeline.py` | City-level pipeline — scores city/country pairs |
| `destinations.csv` | City-level input/output — one row per destination |
| `country_pipeline.py` | Country-level pipeline — scores whole countries |
| `countries.csv` | Country-level input/output — one row per country |
| `.env` | API keys (not committed to version control) |

Two separate pipelines exist because city-level and country-level destinations
have meaningfully different data needs — a country guide shows top cities to
visit, regional highlights, and border/visa context, while a city guide shows
neighbourhoods, specific restaurants, and transit cards. The pipelines share
the same scoring framework (5 pillars, same weights) but use different Wikivoyage
lookup strategies and different Claude AI prompt fields.

---

## Setup

1. Install dependencies:
   ```bash
   pip install requests pandas numpy beautifulsoup4 python-dotenv anthropic --break-system-packages
   ```

2. Fill in `.env`:
   ```
   APIFY_TOKEN=apify_api_xxxxxxxxxxxxxxxxxxxx   # required
   AVIATIONSTACK_API_KEY=                       # optional — nearest airport
   AERODATABOX_API_KEY=                         # optional — substitute for AviationStack
   AHREFS_API_KEY=                              # optional — SEO keyword data (paid Ahrefs plan)
   GEOAPIFY_API_KEY=                            # optional — wv_see/do/eat gaps + nomad coworking count
   ANTHROPIC_API_KEY=                           # optional — AI narrative guide fields
   ```
   - `APIFY_TOKEN` is required for the sentiment, affordability, and infrastructure
     pillars (TripAdvisor + Numbeo). The buzz pillar no longer uses Apify at all —
     it's Time Out/Condé Nast (free scrape) + Ahrefs (optional, see below).
   - Climate, language, timezone, currency, power plug, and Wikivoyage fields use
     free APIs or static lookups with **no key needed**.
   - Airport lookup, SEO keyword data, Geoapify, and Claude AI narrative fields are
     optional — leave keys blank to skip them gracefully.
   - Without `GEOAPIFY_API_KEY`, `nomad_friendliness_score` falls back to Numbeo
     internet data + visa bonus only (often `None` if Numbeo doesn't return internet
     data either).
   - Without `ANTHROPIC_API_KEY`, the four narrative fields (`getting_around`,
     `local_cuisine`, `tipping_culture`, `safety_tips`) stay `None`.

3. Add destinations to `destinations.csv`. **`destination`, `city`, and `country`
   must all be filled in** — every other column is populated by the script.
   > ⚠️ `city` is required. Leaving it blank causes Wikivoyage, airport, and
   > timezone lookups to return garbage data for unrelated places.

---

## Running it

```bash
# Run everything (default CSV = destinations.csv)
python destination_pipeline.py

# Run specific destinations only
python destination_pipeline.py --destinations "Bali Indonesia" "Bangkok Thailand"

# Skip specific pillars or sections
python destination_pipeline.py --skip nomad buzz guide
python destination_pipeline.py --skip ai          # skip only the Claude AI narrative fields

# Resume after a crash — skips destinations already scored
python destination_pipeline.py --resume

# Use a different CSV
python destination_pipeline.py --csv my_destinations.csv
```

### Testing ONE data source for ONE destination

`--test-api` bypasses the CSV entirely — no read, no write, no scoring. It
just calls one fetch function and pretty-prints the raw result. Use this to
quickly check whether an API/actor is returning what's expected before
running a full (slower, costlier) pipeline run.

```bash
python destination_pipeline.py --test-api numbeo --destinations "Bali Indonesia"
python destination_pipeline.py --test-api geoapify-coworking --destinations "Bali Indonesia"
python destination_pipeline.py --test-api geoapify-places --destinations "New York, United States"
python destination_pipeline.py --test-api tripadvisor --destinations "Tokyo Japan"
python destination_pipeline.py --test-api wikivoyage --destinations "Tokyo Japan"
python destination_pipeline.py --test-api seo --destinations "Bali Indonesia"
python destination_pipeline.py --test-api editorial --destinations "Tokyo Japan"
python destination_pipeline.py --test-api country-info --destinations "Bali Indonesia"
python destination_pipeline.py --test-api claude-guide --destinations "Bali Indonesia"
```

Available `--test-api` values: `tripadvisor`, `numbeo`, `geocode`,
`geoapify-coworking`, `geoapify-places`, `wikivoyage`, `climate`, `currency`,
`country-info`, `airport`, `seo`, `editorial`, `claude-guide`.

Accepts `"City Country"` (space-separated) or `"City, Country"` (comma —
needed for multi-word countries like "United States"). The destination
doesn't need to exist in the CSV.

---

## Rank Metric Framework

Final composite score = weighted sum of 5 pillars (renormalised if a pillar has
no data for a destination):

| Pillar | Weight | Data source | Notes |
|---|---|---|---|
| Traveller sentiment | 25% | TripAdvisor (Apify) | City rating + review volume |
| Affordability | 25% | Numbeo (Apify) | Cost of living vs NYC baseline, inverted |
| Tourism infrastructure | 15% | TripAdvisor (Apify) | Attraction count + avg rating |
| Digital nomad friendliness | 20% | Numbeo internet (best-effort) + Geoapify coworking count | + visa-on-arrival bonus (+10). See "Digital Nomad Pillar Rebuild" below |
| Social & cultural buzz | 15% | Time Out + Condé Nast (scraped) + Ahrefs search volume | 50% editorial rank, 50% search-volume proxy. See "Buzz Pillar Rebuild" below |

`rank_explanation` is generated with simple thresholds: pillar score ≥ 70 = strength,
≤ 40 = weakness. Edit `HIGH_THRESHOLD` / `LOW_THRESHOLD` and the phrase dicts
(`HIGH_PHRASES`, `LOW_PHRASES`) near the top of the explanation section to tune wording.

---

## Apify Actors (2 total — each runs ONCE per pipeline execution)

| Actor | Covers | Batched input |
|---|---|---|
| `maxcopell/tripadvisor` | Sentiment + Infrastructure | `startUrls` array (2 runs: geos, attractions) |
| `parseforge/numbeo-scraper` | Affordability + Nomad internet (best-effort) | `startUrls` array |

Both of these have returned **real, verified output** during development
(unlike the removed NomadList/Instagram/TikTok actors — see the two
"Pillar Rebuild" sections below).

**Cost model**: batching avoids paying the per-run compute-unit (CU) startup
overhead once per destination. Pay-per-result (PPE) cost is unaffected — it's
based on total results returned either way.

> ⚠️ **Before running on the full destination list**: the array-input field
> name above (`startUrls`) was confirmed via a 400 error message from the
> TripAdvisor actor. Run a 2–3 destination test first
> (`--destinations "City Country" "City2 Country2"`) and check the Apify
> Console run output. If an actor only returns results for the first item in
> an array, that actor's batch function (in the "BATCHED FETCHES" section)
> needs its input key adjusted.

---

## Digital Nomad Pillar Rebuild (NomadList actor removed)

The original design used `acia/nomad-list-cities-and-cost-of-living-scr`
(a community Apify actor scraping NomadList). Across several attempts its
output schema was never documented and either returned no matching items,
or matched items with none of the ~30 candidate field names tried. NomadList
itself has no official public API — every "NomadList scraper" on Apify is
an unofficial, low-adoption (2-5 users) community actor with the same
fundamental problem.

The pillar was rebuilt using sources **already proven working** elsewhere in
this pipeline:

| Sub-signal | Source | Notes |
|---|---|---|
| `nomad_wifi_speed_mbps` | Numbeo batch (`internet_speed_mbps`) | Best-effort, tried via `_first_present()` against several field-name variants. Numbeo's **cost-of-living** scraper may simply not include internet data at all — that lives on Numbeo's separate **quality-of-life** pages, which this pipeline doesn't scrape. `fetch_numbeo_batch()` logs the actual keys returned and warns if no internet-like key exists; if so, this stays `None` for every destination by design, not by bug |
| `nomad_coworking_count` | Geoapify Places, category `office.coworking`, within `GEOAPIFY_RADIUS_M` (8km) of the destination's geocoded coordinates | Same Geoapify integration already used for wv_see/do/eat — reuses one geocode call per destination (see `run_pipeline`'s `coords` variable). **Requires `GEOAPIFY_API_KEY`** — if blank, `run_pipeline` logs a warning at startup and this stays `None` |
| `visa_ease_bonus` | Static `VISA_ON_ARRIVAL` lookup (+10) | Unchanged from original design |

**If both `nomad_wifi_speed_mbps` and `nomad_coworking_count` are blank**, check
the run log for two things: the `[Numbeo] Sample item keys: [...]` line (does
any key contain "internet"/"wifi"/"speed"?) and whether the
`[Nomad] GEOAPIFY_API_KEY is not set...` warning fired at startup. The latter
is the more common/fixable cause — sign up for a free Geoapify key
(3,000 req/day) and set it in `.env`.

`nomad_friendliness_score` = average of whichever of (wifi, coworking) sub-scores
are available, plus the visa bonus, capped at 100. If **neither** wifi nor
coworking data is available, `nomad_friendliness_score` is left `None`
(rather than reporting a score based on the visa bonus alone) and a warning
is logged — `compute_composite()` renormalises the other 4 pillars' weights
in that case.

The `nomad_score` CSV column (NomadList's raw "life score", never successfully
populated) has been **removed** from `SCORE_COLUMNS`. If your CSV still has
this column from a previous run, it's harmless to leave or delete manually.

---

## Buzz Pillar Rebuild (Instagram/TikTok actors removed)

Same underlying issue as the NomadList actor: `apify/instagram-scraper` and
`clockworks/tiktok-scraper` were wired up with guessed `hashtags`-array input
and `postsCount`/item-count output assumptions that were **never validated
against real output** during development — the same class of risk that caused
repeated problems with the NomadList actor.

`buzz_score` is still 50% editorial + 50% "social volume", but the social
volume half now comes from **Ahrefs search volume** (`seo_search_volume` for
`"{city} travel"`) instead of Instagram/TikTok counts:

| Component | Source | Notes |
|---|---|---|
| Editorial (50%) | Time Out + Condé Nast (scraped once, unchanged) | Per-source fallback of 20.0 if a destination isn't on either list |
| Social volume (50%) | Ahrefs `seo_search_volume` for `"{city} travel"`, log-scaled (cap 100,000) | Falls back to 20.0 if `AHREFS_API_KEY` isn't set or Ahrefs returns no volume — same constant used for the editorial fallback |

**Shared fetch**: `fetch_seo_keyword_data()` is called **once per destination**
in `run_pipeline()` (not inside `score_buzz()` or `fetch_guide_info()`), and
its result is passed to `score_buzz()` for scoring AND merged into the guide
columns (`seo_search_volume`, `seo_keyword_difficulty`, `seo_cpc`,
`seo_top_related_query`) if `guide` isn't skipped. This avoids paying for
Ahrefs' 50-unit minimum twice per destination.

**If `AHREFS_API_KEY` isn't configured**: `buzz_score` becomes effectively
~50% editorial / ~50% flat-20.0 — i.e. mostly determined by whether a
destination is on the Time Out / Condé Nast lists at all. This is a real
coverage limitation for non-editorial-listed destinations; if buzz scores
look too flat across your destination list, this is the first thing to check.

The `instagram_hashtag_count` and `tiktok_mention_count` CSV columns have been
**removed** from `SCORE_COLUMNS`. If your CSV still has these columns from a
previous run, it's harmless to leave or delete manually.

---

## Travel Guide Fields (display-only, not scored)

### Factual fields (free APIs / static lookups — no key needed)

| Field | Source | Notes |
|---|---|---|
| `avg_temp_c`, `total_rainfall_mm`, `best_months_to_visit` | Open-Meteo (free, no key) | Based on last 365 days of historical data |
| `language` | Static dict (`COUNTRY_INFO_STATIC` in script) | First/primary official language. Add new countries to the dict as needed |
| `timezone` | Open-Meteo geocoding (free, no key) | Fetched alongside `language`/`currency` in `fetch_country_info()`. Searches up to 5 geocoding results and filters by country name to avoid city-name collisions (e.g. "Bali" returning India instead of Indonesia) |
| `currency_code`, `exchange_rate_usd` | Static dict (`COUNTRY_INFO_STATIC`) + frankfurter.app (free, no key) | Currency code from static dict; live exchange rate vs USD from frankfurter.app. **Note**: restcountries.com was removed — their v3 API was deprecated in 2025. Minor currencies (e.g. MVR for Maldives) may not be in frankfurter's list; `exchange_rate_usd` stays `None` in that case |
| `visa_status` | Static lookup (`VISA_ON_ARRIVAL`, `VISA_FREE_OR_EVISA_COUNTRIES`) | **Simplified** — varies by traveller nationality, always tell users to verify |
| `power_plug_type` | Static dict (`POWER_PLUG_TYPES` in script) | Plug type + voltage (e.g. "Type A/B (100V)"). Add new countries to the dict as needed. Returns `None` if country is not in the dict |
| `daily_budget_backpacker/midrange/luxury` | Derived from Numbeo cost-of-living index | Scaled from NYC-baseline daily spend ($70/$150/$400) |
| `nearest_airport_name`, `nearest_airport_iata` | AviationStack (primary) → AeroDataBox (substitute) | Free tiers: AviationStack 100 req/month, AeroDataBox more generous |
| `wikivoyage_title`, `wikivoyage_summary`, `wikivoyage_url` | Wikivoyage REST API (free, no key) | Canonical destination **name** + short description. Title resolution explicitly excludes country-level pages (e.g. "United States") and district sub-pages (e.g. "New York City/Lower Manhattan") — see `find_wikivoyage_article()` |
| `wv_see`, `wv_do`, `wv_eat` | Wikivoyage wikitext (primary) → Geoapify Places (supplement, free key) | Lists of attraction/activity/restaurant names from Wikivoyage's See/Do/Eat sections. Each section only matches its own template type (`{{see\|...}}`/`{{do\|...}}`/`{{eat\|...}}` + generic `{{listing\|...}}`/`{{marker\|...}}`) so cross-section contamination is avoided. A denylist filters out discount-pass products (CityPASS, Go City, etc.). If Wikivoyage returns fewer than `MIN_WIKIVOYAGE_LISTINGS` (3) items for a section, Geoapify supplements using the destination's coordinates + category — Wikivoyage's items are kept and listed first |
| `seo_search_volume`, `seo_keyword_difficulty`, `seo_cpc`, `seo_top_related_query` | Ahrefs API v3 Keywords Explorer (`overview` endpoint) | **Paid Ahrefs plan required** (API access add-on). Min 50 units/request; 3 candidate keywords bundled per destination into one call |

### AI narrative fields (Claude API — requires `ANTHROPIC_API_KEY`)

| Field | Description |
|---|---|
| `getting_around` | 2–3 sentences on in-city transport options (metro, taxi, tuk-tuk, rideshare, etc.) |
| `local_cuisine` | 2–3 signature dishes or drinks with a short description of each |
| `tipping_culture` | 1–2 sentences on local tipping norms and expectations |
| `safety_tips` | 1–2 sentences on general safety level and the key precaution for travellers |

All four are generated in a **single Claude API call** per destination (`claude-haiku-4-5-20251001`)
inside `fetch_claude_guide_fields()`. The model is prompted to return plain JSON only.
If `ANTHROPIC_API_KEY` is not set, all four stay `None` and a warning is logged — everything
else in the pipeline runs normally. Skip with `--skip ai` to suppress the warning during
testing runs where you don't want AI fields populated.

Skip all guide fields with `--skip guide`. Use `--skip ai` to skip only the Claude AI
narrative fields while keeping the rest of the guide.

---

---

## Country Pipeline (`country_pipeline.py`)

Run identically to `destination_pipeline.py` but against `countries.csv`:

```bash
# Run all countries
python country_pipeline.py

# Run specific countries
python country_pipeline.py --countries "Thailand" "Maldives"

# Skip pillars or sections
python country_pipeline.py --skip nomad buzz
python country_pipeline.py --skip ai

# Resume a partial run
python country_pipeline.py --resume

# Test one data source
python country_pipeline.py --test-api wikivoyage --countries "Thailand"
python country_pipeline.py --test-api claude-guide --countries "Japan"
python country_pipeline.py --test-api country-info --countries "Maldives"
```

Available `--test-api` values: `tripadvisor`, `numbeo`, `geocode`, `wikivoyage`,
`climate`, `country-info`, `airport`, `seo`, `editorial`, `claude-guide`.

### Key differences from the city pipeline

| Aspect | City pipeline (`destination_pipeline.py`) | Country pipeline (`country_pipeline.py`) |
|---|---|---|
| Input columns | `destination`, `city`, `country` | `destination`, `country` (no `city`) |
| Capital city | n/a | Derived from `COUNTRY_CAPITALS` static dict |
| Numbeo lookup | Uses `city` | Uses the country's capital city |
| TripAdvisor | Searches `city` | Searches `country` name |
| Wikivoyage | Finds city-level article, excludes country articles | Targets country-level article, excludes sub-area pages |
| Claude AI fields | `getting_around`, `local_cuisine`, `tipping_culture`, `safety_tips` (4) | `top_cities`, `highlights`, `getting_around`, `local_cuisine`, `tipping_culture`, `safety_tips` (6) |
| Score column | `destination_score` / `destination_rank` | `country_score` / `country_rank` |
| `wv_see`/`wv_do`/`wv_eat` | Yes | No — replaced by `top_cities` and `highlights` (AI) |
| `main_airport_iata` | Nearest airport to `city` | Main international gateway of the capital |

### countries.csv schema

Required input columns: `destination`, `country`.
(`destination` is the display name, e.g. "Thailand"; `country` is the same value
used for all API lookups.)

All other columns are auto-populated by the script (same pattern as destinations.csv).

> ⚠️ If a country's capital is not in `COUNTRY_CAPITALS`, the script logs a warning
> and falls back to the country name itself. Add it to the dict at the top of
> `country_pipeline.py`.

---

## City CSV Schema

Required input columns: `destination`, `city`, `country`.

> ⚠️ `city` is required and must be a valid city name (not a country name). Leaving it
> blank or setting it to the country name causes Wikivoyage, airport, and timezone lookups
> to return data for unrelated places.

All other columns in `SCORE_COLUMNS` (top of script) are auto-populated:
sentiment, affordability, infrastructure, nomad, and buzz sub-fields; the
travel guide fields above; and the final `destination_score`,
`destination_rank`, `rank_explanation`, `last_updated`.

String columns (`STRING_COLUMNS`) are explicitly cast to `object` dtype on load
to avoid a pandas float64/string conflict when writing values like dates and
text explanations into initially-empty columns.

---

## Known Limitations / Follow-ups

- **Visa status** is a generalisation, not nationality-specific — needs a
  disclaimer wherever it's shown on the destination page.
- **Time Out / Condé Nast scraping** depends on page structure; if either site
  redesigns, `fetch_editorial_rankings()` may need its selectors updated.
- **AviationStack free tier** is capped at 100 requests/month — fine for
  periodic runs, but don't run `--resume` repeatedly without `--skip guide`
  if you're near the limit.
- **Ahrefs API costs money per run, and now affects TWO pillars** — each
  destination's SEO lookup costs a minimum of 50 API units (3 keywords
  bundled into 1 request), fetched ONCE and shared between the guide's SEO
  columns and the buzz pillar's social-volume signal. Factor this into your
  Ahrefs plan's monthly unit allowance before running on large destination
  lists. Note: `--skip guide` does NOT skip this fetch if `buzz` is still
  active — use `--skip buzz guide` together to avoid it entirely during
  testing.
- **`language` and `power_plug_type` use static dicts** — new destinations in
  countries not already in `COUNTRY_INFO_STATIC` or `POWER_PLUG_TYPES` will
  return `None` for those fields. Add the country to both dicts at the top of
  the script.
- **`exchange_rate_usd` may be `None` for minor currencies** (e.g. Maldivian
  Rufiyaa MVR, Lao Kip LAK) that frankfurter.app doesn't carry. This is
  expected — the field is display-only and not used in scoring.
- **wv_see/wv_do/wv_eat depend on Wikivoyage's wikitext structure** — these
  are parsed from `{{see|...}}`/`{{do|...}}`/`{{eat|...}}` listing templates
  via regex. If a Wikivoyage article uses a non-standard format (e.g. plain
  prose instead of listing templates), the section may come back empty and
  fall through to Geoapify even though Wikivoyage technically "has" content
  for it — this is a coverage limitation, not a bug.
- **Large cities organized by district** (e.g. New York City, Tokyo, London)
  often have minimal or no `{{eat|...}}`/`{{see|...}}` templates on their
  main article — the actual listings live in district sub-pages, which are
  deliberately excluded (see `find_wikivoyage_article()`). For these cities,
  expect Geoapify to do most of the work for wv_see/wv_do/wv_eat — this is
  expected, not a sign the resolver picked the wrong page.
- **Batch input field names** for Apify actors — see warning above, verify
  with a small test run before scaling up.
- **`office.coworking` Geoapify category is unverified live** (same caveat
  as the rest of the Geoapify integration — couldn't test live API calls
  during development). If `nomad_coworking_count` stays empty/None across
  all destinations even with `GEOAPIFY_API_KEY` set, check the warning logs
  for a Geoapify 400 on the 'coworking' category — Geoapify's actual category
  name may differ slightly (e.g. `commercial.coworking_space`). Update
  `GEOAPIFY_CATEGORIES["coworking"]` accordingly.
- **Claude AI narrative fields** are generated by `claude-haiku-4-5-20251001`.
  If the model is upgraded in future, update the `model=` parameter in
  `fetch_claude_guide_fields()`. Content is generated once per pipeline run
  and cached in the CSV — re-running with `--resume` will not regenerate
  AI fields for already-scored destinations.

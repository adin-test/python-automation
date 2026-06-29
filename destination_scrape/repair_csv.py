"""
One-shot CSV repair script.
Run: python repair_csv.py
Fixes destinations.csv in-place.
"""
import csv
import os
import re
import pandas as pd

TARGET = os.path.join(os.path.dirname(__file__), "destinations.csv")

# Canonical column order (must match destination_pipeline.py SCORE_COLUMNS)
KEY_COLS = ["destination", "city", "country"]
SCORE_COLS = [
    "tripadvisor_rating", "tripadvisor_reviews", "sentiment_score",
    "numbeo_col_index", "numbeo_restaurant_index", "numbeo_local_purchasing", "affordability_score",
    "tripadvisor_attraction_count", "tripadvisor_attraction_avg_rating", "infrastructure_score",
    "nomad_wifi_speed_mbps", "nomad_coworking_count", "visa_ease_bonus", "nomad_friendliness_score",
    "timeout_rank", "cntraveller_rank", "buzz_score",
    "avg_temp_c", "total_rainfall_mm", "best_months_to_visit",
    "currency_code", "exchange_rate_usd", "language", "timezone",
    "visa_status", "power_plug_type",
    "daily_budget_backpacker", "daily_budget_midrange", "daily_budget_luxury",
    "nearest_airport_name", "nearest_airport_iata",
    "wikivoyage_title", "wikivoyage_summary", "wikivoyage_url",
    "wv_see", "wv_do", "wv_eat",
    "seo_search_volume", "seo_keyword_difficulty", "seo_cpc", "seo_top_related_query",
    "getting_around", "local_cuisine", "tipping_culture", "safety_tips",
    "destination_score", "destination_rank", "rank_explanation", "last_updated",
]
EXPECTED_COLS = KEY_COLS + SCORE_COLS

# Load — pandas handles multi-line quoted fields correctly
print(f"Loading {TARGET} ...")
df = pd.read_csv(TARGET, dtype=str, on_bad_lines="warn")

print(f"  Raw shape: {df.shape}")
print(f"  Raw columns ({len(df.columns)}): {list(df.columns)}")

# 1. Strip corruption from any column names (e.g. "safety_tips;;;;;;")
df.columns = [re.sub(r"[;]+$", "", c).strip() for c in df.columns]

# 2. Drop rows that are completely empty (all NaN)
df = df.dropna(how="all")

# 3. Drop rows where 'destination' looks like it's actually a continuation of
#    a multi-line field that pandas accidentally split (the destination cell
#    won't start with a city name — it will be a long prose sentence).
#    Heuristic: destination cell contains a space and is longer than 60 chars.
def looks_like_overflow(val):
    if pd.isna(val):
        return True
    s = str(val).strip()
    return len(s) > 80 and "," in s and s[0].islower()

before = len(df)
df = df[~df["destination"].apply(looks_like_overflow)]
dropped = before - len(df)
if dropped:
    print(f"  Dropped {dropped} overflow/empty rows.")

# 4. Keep only expected columns (drop old/extra ones).
#    Add any missing columns as empty strings.
existing = [c for c in EXPECTED_COLS if c in df.columns]
missing  = [c for c in EXPECTED_COLS if c not in df.columns]
extra    = [c for c in df.columns if c not in EXPECTED_COLS]

print(f"  Keeping: {len(existing)} columns")
print(f"  Adding (empty): {missing}")
print(f"  Dropping: {extra}")

for col in missing:
    df[col] = None

df = df[EXPECTED_COLS]

# 5. Normalise empty strings → NaN for numeric columns
for col in df.columns:
    if col not in ["destination", "city", "country"]:
        df[col] = df[col].replace({"": None, "nan": None, "NaN": None})

# 6. Re-save with QUOTE_ALL
# Save to a temp file first in case the original is locked by Excel/another app
import tempfile, shutil

out = TARGET
try:
    df.to_csv(out, index=False, quoting=csv.QUOTE_ALL)
    print(f"  Saved {len(df)} rows × {len(df.columns)} columns → {out}")
except PermissionError:
    backup = TARGET.replace(".csv", "_fixed.csv")
    df.to_csv(backup, index=False, quoting=csv.QUOTE_ALL)
    print(f"  destinations.csv is locked (close Excel/the file viewer first).")
    print(f"  Saved repaired version to: {backup}")
    print(f"  Once you close it, rename {os.path.basename(backup)} → destinations.csv")
print("Done.")

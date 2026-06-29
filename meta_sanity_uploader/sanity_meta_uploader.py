"""
FlyFairly Sanity Studio — Meta Description Bulk Uploader
=========================================================
Reads column B (search term) and column C (meta description) from a spreadsheet,
then for each row:
  1. Navigates to https://flyfairly.sanity.studio/content
  2. Clicks the content-type nav item
  3. Searches for the row's slug/title
  4. Opens the first result
  5. Clears and fills seo.metaDescription
  6. Clicks Publish and waits for confirmation
  7. Repeats for the next row

Install:
    pip install playwright pandas openpyxl
    python -m playwright install chromium

Run:
    python sanity_meta_uploader.py data.xlsx
    python sanity_meta_uploader.py data.csv
    python sanity_meta_uploader.py data.xlsx --start-row 5   # resume from row 5
"""

import asyncio
import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
from playwright.async_api import TimeoutError as PWTimeout
from playwright.async_api import async_playwright

# ─────────────────────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────────────────────

CONFIG = {
    "base_url":   "https://flyfairly.sanity.studio/content",
    "headless":   False,
    "slow_mo":    120,      # ms between Playwright actions
    "timeout":    30_000,   # general element timeout (ms)
    "pub_timeout": 60_000,  # max wait for publish confirmation (ms)
}

# ─────────────────────────────────────────────────────────────
#  LOGGING
# ─────────────────────────────────────────────────────────────

def setup_logger() -> logging.Logger:
    os.makedirs("logs", exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    logger = logging.getLogger("sanity_meta")
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s  %(levelname)-8s  %(message)s")
    fh = logging.FileHandler(f"logs/sanity_meta_{ts}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)
    return logger

log = setup_logger()

# ─────────────────────────────────────────────────────────────
#  PROGRESS
# ─────────────────────────────────────────────────────────────

PROGRESS_FILE = "sanity_meta_progress.json"

def load_progress() -> dict:
    if Path(PROGRESS_FILE).exists():
        try:
            with open(PROGRESS_FILE, encoding="utf-8") as f:
                p = json.load(f)
            log.info(f"Resumed progress — {len(p.get('done', []))} rows already done")
            return p
        except Exception:
            pass
    return {"done": [], "failed": []}

def save_progress(progress: dict) -> None:
    with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
        json.dump(progress, f, indent=2, ensure_ascii=False)

# ─────────────────────────────────────────────────────────────
#  DATA
# ─────────────────────────────────────────────────────────────

def load_sheet(path: str) -> pd.DataFrame:
    p = Path(path)
    if p.suffix.lower() in {".xlsx", ".xls"}:
        df = pd.read_excel(p, header=None)
    else:
        df = pd.read_csv(p, header=None)
    # Use iloc so column headers don't matter — col B = index 1, col C = index 2
    df = df[[1, 2]].copy()
    df.columns = ["search_term", "meta_description"]
    df = df.dropna(subset=["search_term"])
    df["search_term"]     = df["search_term"].astype(str).str.strip()
    df["meta_description"] = df["meta_description"].fillna("").astype(str).str.strip()
    # Drop header row if it looks like text labels
    if df.iloc[0]["search_term"].lower() in {"b", "search", "slug", "title", "search term", "url"}:
        df = df.iloc[1:].reset_index(drop=True)
    log.info(f"Loaded {len(df)} rows from {p.name}")
    return df

# ─────────────────────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────────────────────

async def pause(prompt: str) -> str:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: input(prompt))

# ─────────────────────────────────────────────────────────────
#  AUTOMATION STEPS
# ─────────────────────────────────────────────────────────────

async def manual_login(page) -> None:
    log.info("Opening Sanity Studio — please sign in…")
    await page.goto(CONFIG["base_url"], wait_until="domcontentloaded")
    await pause("  >>> Sign in to Sanity Studio, then press Enter here to continue: ")
    log.info("Login confirmed — starting automation")


async def navigate_to_content(page) -> None:
    """Go back to the /content root between rows."""
    await page.goto(CONFIG["base_url"], wait_until="domcontentloaded")
    await page.wait_for_timeout(1_000)


async def click_nav_item(page) -> None:
    """Step 3 — click the content-type nav span."""
    nav_xpath = '//*[@id="sanity"]/div/div[1]/div/div/div[1]/span'
    try:
        nav = page.locator(f"xpath={nav_xpath}")
        await nav.wait_for(state="visible", timeout=CONFIG["timeout"])
        await nav.click()
        await page.wait_for_timeout(1_000)
        log.info("  Nav item clicked")
    except PWTimeout:
        log.warning("  Nav XPath timed out — trying first sidebar link")
        await page.locator('[data-ui="MenuItem"]').first.click()
        await page.wait_for_timeout(1_000)


async def search_and_click_first_result(page, term: str) -> None:
    """Steps 4 & 5 — clear the search box, type the term, wait for the first
    result to appear in the dropdown, then click it."""
    search_css = 'input[aria-label="Recent searches"], input[placeholder="Search"]'

    # Candidate selectors for the first dropdown result (tried in order)
    result_selectors = [
        '[role="option"]',
        '[data-testid="default-preview"]',
        '[data-ui="MenuItem"]',
    ]

    # ── 4a. Locate and clear the search field ──────────────────
    try:
        field = page.locator(search_css).first
        await field.wait_for(state="visible", timeout=CONFIG["timeout"])
        await field.click(click_count=3)   # triple-click to select all existing text
        await page.wait_for_timeout(1_000)
        await field.press("Control+a")
        await page.wait_for_timeout(1_000)
        await field.press("Delete")
        await page.wait_for_timeout(1_000)
        await field.fill("")                # ensure it's empty
        await page.wait_for_timeout(1_000)
        log.info("  Search field cleared")
    except PWTimeout:
        raise RuntimeError(f"Search field not found for term: {term!r}")

    # ── 4b. Type the search term ────────────────────────────────
    await field.type(term, delay=60)
    log.info(f"  Typed search term: {term!r}")
    await page.wait_for_timeout(2_000)  # let search results load

    # ── 4c. Wait for the first result to appear ─────────────────
    result_appeared = False
    for sel in result_selectors:
        try:
            await page.locator(sel).first.wait_for(state="visible", timeout=CONFIG["timeout"])
            log.info(f"  Results loaded (matched: {sel})")
            result_appeared = True
            break
        except PWTimeout:
            continue

    if not result_appeared:
        raise RuntimeError(f"No search results appeared for term: {term!r}")

    # ── 5. Select the top result via keyboard (most reliable) ───
    await field.press("ArrowDown")      # highlight first item
    await page.wait_for_timeout(1_000)
    await field.press("Enter")          # confirm selection
    log.info("  First result selected (ArrowDown + Enter)")
    await page.wait_for_timeout(1_000)


async def fill_meta_description(page, text: str) -> None:
    """Step 6 — clear seo.metaDescription and fill with new text."""
    # Sanity field IDs use dots in the id attribute; XPath handles this natively
    field_xpath = '//*[@id="seo.metaDescription"]'
    try:
        field = page.locator(f"xpath={field_xpath}")
        await field.wait_for(state="visible", timeout=CONFIG["timeout"])
        await field.click()
        await page.wait_for_timeout(1_000)
        await field.press("Control+a")
        await page.wait_for_timeout(1_000)
        await field.press("Delete")
        await page.wait_for_timeout(1_000)
        await field.fill("")
        await page.wait_for_timeout(1_000)
        current = await field.input_value()
        if current:
            # JS fallback for stubborn fields
            await field.evaluate(
                "el => { el.value = ''; el.dispatchEvent(new Event('input',{bubbles:true})); }"
            )
            await page.wait_for_timeout(1_000)
        await field.fill(text)
        await page.wait_for_timeout(1_000)
        log.info(f"  Meta description filled ({len(text)} chars)")
    except PWTimeout:
        raise RuntimeError("seo.metaDescription field not found")


async def click_publish(page) -> None:
    """Step 7 — click the Publish button."""
    selectors = [
        '[data-testid="action-publish"]',                        # most reliable — stable test id
        'button[data-ui="Button"]:has-text("Publish")',
        'xpath=/html/body/div[1]/div/div[2]/div/div/div[1]/div[7]/div/div[2]/div/div/div/div/div[3]/div/div/div/div/div[2]/div/div/button',
    ]
    for sel in selectors:
        try:
            btn = page.locator(sel).first
            await btn.wait_for(state="visible", timeout=CONFIG["timeout"])
            await btn.wait_for(state="attached", timeout=CONFIG["timeout"])
            if await btn.is_enabled():
                await btn.click()
                await page.wait_for_timeout(1_000)
                log.info(f"  Publish clicked ({sel[:60]})")
                return
        except (PWTimeout, Exception):
            continue
    raise RuntimeError("Publish button not found — check selectors")


async def wait_for_publish(page) -> None:
    """Wait until Sanity shows 'Published just now' in the document status bar."""
    try:
        await page.wait_for_selector(
            'span:has-text("Published just now")',
            timeout=CONFIG["pub_timeout"],
        )
        log.info("  Publish confirmed — 'Published just now' detected")
    except PWTimeout:
        log.warning("  'Published just now' not detected within timeout — proceeding anyway")
    await page.wait_for_timeout(1_000)


# ─────────────────────────────────────────────────────────────
#  MAIN LOOP
# ─────────────────────────────────────────────────────────────

async def run(spreadsheet: str, start_row: int = 0) -> None:
    df = load_sheet(spreadsheet)
    progress = load_progress()

    stats = {"ok": 0, "skip": 0, "fail": 0}

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(
            headless=CONFIG["headless"],
            slow_mo=CONFIG["slow_mo"],
        )
        context = await browser.new_context()
        page = await context.new_page()
        page.set_default_timeout(CONFIG["timeout"])

        await manual_login(page)

        for idx, row in df.iterrows():
            if idx < start_row:
                continue

            term  = row["search_term"]
            meta  = row["meta_description"]
            key   = f"row_{idx}_{term}"

            print(f"\n{'─'*55}")
            log.info(f"Row {idx + 1}/{len(df)}  |  search: {term!r}")

            if key in progress["done"]:
                log.info("  Already done — skipping")
                stats["skip"] += 1
                continue

            try:
                await navigate_to_content(page)
                await click_nav_item(page)
                await search_and_click_first_result(page, term)
                await fill_meta_description(page, meta)
                await click_publish(page)
                await wait_for_publish(page)

                progress["done"].append(key)
                save_progress(progress)
                stats["ok"] += 1
                log.info(f"  Row {idx + 1} DONE")

            except Exception as e:
                log.error(f"  Row {idx + 1} FAILED: {e}")
                progress["failed"].append({"key": key, "error": str(e)})
                save_progress(progress)
                stats["fail"] += 1

                answer = await pause(f"  Row {idx + 1} failed. Skip and continue? [Enter=yes / q=quit]: ")
                if answer.strip().lower() == "q":
                    break

        print(f"\n{'='*55}")
        log.info(f"Done  |  OK={stats['ok']}  Skip={stats['skip']}  Fail={stats['fail']}")
        await pause("  Press Enter to close the browser… ")
        await browser.close()


# ─────────────────────────────────────────────────────────────
#  ENTRY POINT
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Sanity Studio meta description uploader")
    parser.add_argument("spreadsheet", help="Path to .xlsx or .csv with search terms (col B) and meta descriptions (col C)")
    parser.add_argument("--start-row", type=int, default=0, metavar="N",
                        help="Skip the first N rows (0-indexed, useful when resuming)")
    args = parser.parse_args()

    asyncio.run(run(args.spreadsheet, args.start_row))

from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from dotenv import load_dotenv
import pandas as pd
import time
import logging
import json
import os
from datetime import datetime

load_dotenv()

# ── CONFIG ────────────────────────────────────────────────────────────────────
EXCEL_FILE   = r"meta_data.xlsx"          # put your file here (col B = slug/name, col C = meta description)
SHEET_NAME   = "Sheet1"                   # change if your sheet has a different name
PROGRESS_FILE = "meta_progress.json"
CMS_LIST_URL  = "https://cms.flyfairly.com/admin/collections/destinations?depth=1&limit=5&page=1&locale=en"
# ─────────────────────────────────────────────────────────────────────────────


class MetaUploader:
    def __init__(self):
        self._setup_logging()
        self.progress = self._load_progress()
        self.logger.info("=== FlyFairly Meta Description Uploader Started ===")

        # Load spreadsheet
        try:
            self.df = pd.read_excel(EXCEL_FILE, sheet_name=SHEET_NAME, header=0)
            # Normalise column names so we can address B and C by position
            self.logger.info(f"Loaded {len(self.df)} rows. Columns: {list(self.df.columns)}")
        except Exception as e:
            self.logger.error(f"Failed to load Excel: {e}")
            raise

        # Start browser
        try:
            service = Service(ChromeDriverManager().install())
            self.driver = webdriver.Chrome(service=service)
            self.driver.maximize_window()
            self.wait = WebDriverWait(self.driver, 15)
            self.logger.info("Browser started")
        except Exception as e:
            self.logger.error(f"Failed to start browser: {e}")
            raise

        self.stats = {"total": len(self.df), "done": 0, "skipped": 0, "failed": 0, "start": datetime.now()}

    # ── LOGGING ───────────────────────────────────────────────────────────────

    def _setup_logging(self):
        if not os.path.exists("logs"):
            os.makedirs("logs")

        self.logger = logging.getLogger("MetaUploader")
        self.logger.setLevel(logging.INFO)
        self.logger.handlers = []

        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        fh = logging.FileHandler(f"logs/meta_{ts}.log", encoding="utf-8")
        ch = logging.StreamHandler()
        fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
        fh.setFormatter(fmt)
        ch.setFormatter(fmt)
        self.logger.addHandler(fh)
        self.logger.addHandler(ch)

    # ── PROGRESS ──────────────────────────────────────────────────────────────

    def _load_progress(self):
        defaults = {"completed": [], "failed": [], "skipped": [], "failed_detail": [], "skipped_detail": []}
        if os.path.exists(PROGRESS_FILE):
            try:
                with open(PROGRESS_FILE) as f:
                    saved = json.load(f)
                # Merge: keep saved values but add any missing keys (handles old progress files)
                defaults.update(saved)
                return defaults
            except Exception:
                pass
        return defaults

    def _save_progress(self):
        with open(PROGRESS_FILE, "w") as f:
            json.dump(self.progress, f, indent=2)

    # ── HELPERS ───────────────────────────────────────────────────────────────

    def _log_stats(self):
        elapsed = datetime.now() - self.stats["start"]
        done = self.stats["done"]
        remaining = self.stats["total"] - done
        eta = (elapsed.total_seconds() / done * remaining / 60) if done else 0
        self.logger.info(
            f"Progress: {done}/{self.stats['total']} | "
            f"Failed: {self.stats['failed']} | "
            f"Skipped: {self.stats['skipped']} | "
            f"ETA: {eta:.1f} min"
        )

    def _wait_and_find(self, by, value, timeout=15):
        return WebDriverWait(self.driver, timeout).until(
            EC.presence_of_element_located((by, value))
        )

    def _wait_clickable(self, by, value, timeout=15):
        return WebDriverWait(self.driver, timeout).until(
            EC.element_to_be_clickable((by, value))
        )

    # ── CORE WORKFLOW ─────────────────────────────────────────────────────────

    def _login(self):
        email    = os.getenv("CMS_EMAIL")
        password = os.getenv("CMS_PASSWORD")
        if not email or not password:
            raise RuntimeError("CMS_EMAIL or CMS_PASSWORD not set in .env file")

        self.logger.info("Navigating to CMS login page")
        self.driver.get(CMS_LIST_URL)
        time.sleep(2)

        try:
            email_field = self._wait_clickable(By.XPATH, '//*[@id="field-email"]')
            email_field.clear()
            email_field.send_keys(email)

            pwd_field = self._wait_clickable(By.XPATH, '//*[@id="field-password"]')
            pwd_field.clear()
            pwd_field.send_keys(password)

            submit = self._wait_clickable(By.XPATH, '/html/body/section[1]/div/form/div[2]/button')
            submit.click()
            self.logger.info("Login submitted — waiting for CMS to load")
            # Wait until the search box appears — confirms we're past the login screen
            WebDriverWait(self.driver, 30).until(
                EC.presence_of_element_located((By.XPATH, '//*[@id="search-filter-input"]'))
            )
        except Exception as e:
            raise RuntimeError(f"Login failed: {e}")

        self.logger.info("Login confirmed — starting automation.")

    def _process_row(self, idx, search_term, meta_desc, locale):
        self.logger.info(f"Row {idx}: searching for '{search_term}' [{locale}]")

        # ── Step 1: Go to list page ──────────────────────────────────────────
        list_url = CMS_LIST_URL.replace("locale=en", f"locale={locale}")
        self.driver.get(list_url)
        time.sleep(2)

        # ── Step 2: Search ───────────────────────────────────────────────────
        try:
            search_box = self._wait_clickable(By.XPATH, '//*[@id="search-filter-input"]')
            search_box.clear()
            search_box.send_keys(search_term)
        except Exception as e:
            raise RuntimeError(f"Search box not found: {e}")

        # ── Step 3: Click first result ───────────────────────────────────────
        try:
            # Wait until a result containing the search term appears in the table
            first_row = WebDriverWait(self.driver, 20).until(
                EC.presence_of_element_located((
                    By.XPATH,
                    f"//table/tbody/tr[1]/td[2]/a[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '{search_term.lower()}')]"
                ))
            )
            self.driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", first_row)
            time.sleep(0.5)
            self.driver.execute_script("arguments[0].click();", first_row)
            time.sleep(5)
        except Exception as e:
            raise RuntimeError(f"First result row not clickable: {e}")

        # ── Step 4: Click Content tab ─────────────────────────────────────────
        try:
            content_tab = WebDriverWait(self.driver, 15).until(
                EC.element_to_be_clickable((By.XPATH,
                    "//button[contains(@class,'tabs-field__tab-button') and normalize-space()='Content']"
                ))
            )
            self.driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", content_tab)
            time.sleep(0.5)
            self.driver.execute_script("arguments[0].click();", content_tab)
            time.sleep(2)
        except Exception as e:
            raise RuntimeError(f"Content tab not clickable: {e}")

        # ── Step 5: Expand SEO collapsible (if not already open) ─────────────
        try:
            already_visible = self.driver.find_elements(By.XPATH, '//*[@id="field-seoDescription"]')
            if not already_visible:
                toggle = WebDriverWait(self.driver, 10).until(
                    EC.element_to_be_clickable((By.XPATH,
                        '//button[contains(@class,"collapsible__toggle")]'
                    ))
                )
                self.driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", toggle)
                time.sleep(0.5)
                self.driver.execute_script("arguments[0].click();", toggle)
                time.sleep(2)
        except Exception as e:
            raise RuntimeError(f"SEO collapsible expand failed: {e}")

        # ── Step 5: Fill meta description ────────────────────────────────────
        try:
            field = WebDriverWait(self.driver, 20).until(
                EC.presence_of_element_located((By.XPATH, '//*[@id="field-seoDescription"]'))
            )
            # Scroll into view and click via JS to bypass any overlapping element
            self.driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", field)
            time.sleep(0.5)
            self.driver.execute_script("arguments[0].click();", field)
            # Use React's native textarea setter so the framework registers the change
            self.driver.execute_script("""
                var setter = Object.getOwnPropertyDescriptor(
                    window.HTMLTextAreaElement.prototype, 'value'
                ).set;
                setter.call(arguments[0], arguments[1]);
                arguments[0].dispatchEvent(new Event('input',  {bubbles: true}));
                arguments[0].dispatchEvent(new Event('change', {bubbles: true}));
            """, field, meta_desc)
            time.sleep(1)
        except Exception as e:
            raise RuntimeError(f"seoDescription field not found: {e}")

        # ── Step 6: Save ─────────────────────────────────────────────────────
        try:
            save_btn = self._wait_clickable(By.XPATH, '//*[@id="action-save"]')
            save_btn.click()
            # Wait until the save is complete — look for a success indicator or just sleep
            time.sleep(4)
            self.logger.info(f"Row {idx}: saved successfully")
        except Exception as e:
            raise RuntimeError(f"Save button failed: {e}")

    # ── RESUBMIT SUMMARY ─────────────────────────────────────────────────────

    def _print_resubmit_summary(self):
        failed  = self.progress.get("failed_detail", [])
        skipped = self.progress.get("skipped_detail", [])

        sep = "="*55

        if failed:
            self.logger.error(f"\n{sep}")
            self.logger.error(f"NEEDS RESUBMISSION — {len(failed)} FAILED")
            self.logger.error(sep)
            for item in failed:
                self.logger.error(f"  Row {item['row']:>4}  |  {item['search_term']}")
                self.logger.error(f"           Reason: {item['error']}")
            self.logger.error(sep)
        else:
            self.logger.info("No failures this run.")

        if skipped:
            self.logger.warning(f"\n{sep}")
            self.logger.warning(f"SKIPPED — {len(skipped)} ROWS (check these)")
            self.logger.warning(sep)
            for item in skipped:
                self.logger.warning(f"  Row {item['row']:>4}  |  '{item['search_term']}'  —  {item['reason']}")
            self.logger.warning(sep)

        # Also write a plain text resubmit file for easy copy-paste
        if failed or skipped:
            ts = datetime.now().strftime("%Y%m%d_%H%M%S")
            report_path = f"logs/resubmit_{ts}.txt"
            with open(report_path, "w", encoding="utf-8") as f:
                if failed:
                    f.write(f"FAILED ({len(failed)} rows — resubmit these)\n")
                    f.write("-"*50 + "\n")
                    for item in failed:
                        f.write(f"Row {item['row']:>4}  |  {item['search_term']}\n")
                        f.write(f"         Reason: {item['error']}\n\n")
                if skipped:
                    f.write(f"\nSKIPPED ({len(skipped)} rows — review these)\n")
                    f.write("-"*50 + "\n")
                    for item in skipped:
                        f.write(f"Row {item['row']:>4}  |  '{item['search_term']}'  —  {item['reason']}\n")
            self.logger.info(f"Resubmit list saved to: {report_path}")

    # ── RUN ───────────────────────────────────────────────────────────────────

    def run(self):
        try:
            self._login()

            col_b = self.df.columns[1]  # column B — destination name
            col_c = self.df.columns[2]  # column C — meta description
            col_d = self.df.columns[3]  # column D — locale (e.g. "en", "fr")

            for idx, row in self.df.iterrows():
                row_id      = str(idx)
                search_term = str(row[col_b]).strip()
                meta_desc   = str(row[col_c]).strip()
                locale      = str(row[col_d]).strip()

                # Skip blank rows
                if not search_term or search_term.lower() == "nan":
                    reason = "empty search term"
                    self.logger.warning(f"SKIPPED  row {idx+1} | reason: {reason}")
                    self.stats["skipped"] += 1
                    self.progress["skipped"].append(row_id)
                    self.progress["skipped_detail"].append({"row": idx + 1, "search_term": search_term, "reason": reason})
                    self._save_progress()
                    continue

                if not locale or locale.lower() == "nan":
                    reason = "missing locale in column D"
                    self.logger.warning(f"SKIPPED  row {idx+1} | '{search_term}' — {reason}")
                    self.stats["skipped"] += 1
                    self.progress["skipped"].append(row_id)
                    self.progress["skipped_detail"].append({"row": idx + 1, "search_term": search_term, "reason": reason})
                    self._save_progress()
                    continue

                # Skip already processed
                if row_id in self.progress["completed"]:
                    self.logger.info(f"SKIPPED  row {idx+1} | '{search_term}' [{locale}] — already completed in a previous run")
                    self.stats["skipped"] += 1
                    continue

                self.logger.info(f"\n{'='*55}")
                self.logger.info(f"Row {idx+1}/{len(self.df)} | {search_term} [{locale}]")
                self.logger.info(f"{'='*55}")

                try:
                    self._process_row(idx, search_term, meta_desc, locale)
                    self.progress["completed"].append(row_id)
                    self._save_progress()
                    self.stats["done"] += 1
                    self.logger.info(f"SUCCESS  row {idx+1} | '{search_term}'")
                except Exception as e:
                    error_msg = str(e)
                    self.logger.error(f"FAILED   row {idx+1} | '{search_term}' — {error_msg}")
                    self.progress["failed"].append(row_id)
                    self.progress["failed_detail"].append({"row": idx + 1, "search_term": search_term, "error": error_msg})
                    self._save_progress()
                    self.stats["failed"] += 1

                if (self.stats["done"] + self.stats["failed"]) % 5 == 0:
                    self._log_stats()

                time.sleep(1)

        except KeyboardInterrupt:
            self.logger.info("Interrupted by user")
        except Exception as e:
            self.logger.error(f"Fatal error: {e}")
        finally:
            self.logger.info("\n" + "="*55)
            self.logger.info("FINAL STATS")
            self._log_stats()
            self._print_resubmit_summary()
            self._save_progress()
            self.driver.quit()
            self.logger.info("Done. Browser closed.")


if __name__ == "__main__":
    uploader = MetaUploader()
    uploader.run()

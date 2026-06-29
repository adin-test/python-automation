FlyFairly Meta Description Uploader
=====================================

SETUP (first time only)
------------------------
pip install -r requirements.txt


EXCEL FILE FORMAT
-----------------
- Column A : anything (row number, notes, etc.) — ignored
- Column B : destination slug / name to search in CMS  (e.g. "bali")
- Column C : meta description text to paste into seoDescription field
- Row 1    : header row (any labels) — skipped automatically


HOW TO RUN
----------
1. Put your Excel file in this folder and name it  meta_data.xlsx
   (or edit EXCEL_FILE at the top of meta_uploader.py to point to your file)

2. Open a terminal in this folder and run:
       python meta_uploader.py

3. Chrome will open and navigate to the CMS login page.
   Sign in manually, then come back to the terminal and press ENTER.

4. The script will work through every row automatically.
   If it crashes or you stop it, just run it again — completed rows are
   tracked in meta_progress.json and will be skipped.


RESET PROGRESS
--------------
Delete  meta_progress.json  to start from scratch.


LOGS
----
Every run creates a timestamped log in the  logs/  folder.

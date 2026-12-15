# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - weekly new-car price check
# MAGIC Car offers expire, so the cost comparison can't rely on prices typed in once. Every week this notebook:
# MAGIC
# MAGIC 1. Loads `data/vehicle_sources.csv` into `bronze.dim_vehicle_sources` (one row per brand page; adding a brand = adding a row).
# MAGIC 2. Fetches each enabled page politely: honest user agent, robots.txt respected, 2 s between requests, one level of
# MAGIC    same-site links that look like offer or price pages (max 10 per source).
# MAGIC 3. Strips the page to text and asks a Databricks foundation model (`ai_query`) to list every car price on it as JSON.
# MAGIC 4. Accepts a row only if the price appears verbatim in the page text, so the model can't invent a number.
# MAGIC 5. Appends everything, accepted or not, to `bronze.vehicle_offers_history` with the reason.
# MAGIC
# MAGIC `04_fuel_economics` then uses the cheapest current accepted offer per car, or falls back to the manufacturer list price
# MAGIC plus SA on-road costs, and says which one it used (`price_basis`).

# COMMAND ----------
import csv
import datetime
import hashlib
import json
import os
import re

from pyspark.sql import functions as F
from sources import PRICE_RE, load_vehicle_pages, vehicle_pages

try:
    dbutils.widgets.text("catalog", "")
    dbutils.widgets.text("schema_prefix", "")
    dbutils.widgets.text("data_dir", "")
    dbutils.widgets.text("llm_endpoint", "databricks-claude-sonnet-4-5")
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    dbutils.widgets.dropdown("include_disabled", "false", ["false", "true"])
    CATALOG = dbutils.widgets.get("catalog").strip()
    PREFIX = dbutils.widgets.get("schema_prefix").strip()
    DATA_DIR = dbutils.widgets.get("data_dir").strip()
    ENDPOINT = dbutils.widgets.get("llm_endpoint").strip()
    INCLUDE_DISABLED = dbutils.widgets.get("include_disabled") == "true"
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    CATALOG, PREFIX, DATA_DIR, ENDPOINT, INCLUDE_DISABLED, SOURCE_MODE = "", "", "", "databricks-claude-sonnet-4-5", False, "download"
if not CATALOG:
    raise ValueError("Set the 'catalog' parameter to an existing Unity Catalog catalog.")
# Endpoint to try first, then fallbacks (not every model is available in every workspace, e.g. Free Edition).
ENDPOINTS = [e for e in dict.fromkeys([ENDPOINT, "databricks-claude-sonnet-4-5", "databricks-qwen3-next-80b-a3b-instruct", "databricks-meta-llama-3-3-70b-instruct",
                                         "databricks-gpt-oss-120b"]) if e]
for e in ENDPOINTS:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", e):
        raise ValueError(f"Invalid serving endpoint name: {e!r}")
BRONZE = f"{PREFIX}bronze"
B = f"`{CATALOG}`.`{BRONZE}`"
if not DATA_DIR:
    # Default: the repo's data/ folder next to src/ (bundle deploys keep this layout).
    nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    DATA_DIR = "/Workspace" + os.path.dirname(os.path.dirname(os.path.dirname(nb_path))) + "/data"

MAX_CHARS = 40000
CRAWL_TS = datetime.datetime.now(datetime.timezone.utc)
CRAWL_ID = CRAWL_TS.strftime("%Y%m%dT%H%M%SZ")
RAW_DIR = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources/vehicle_offers/{CRAWL_ID}"

# COMMAND ----------
# MAGIC %md ## 1. Sources (seed CSV → `bronze.dim_vehicle_sources`)

# COMMAND ----------
with open(f"{DATA_DIR}/vehicle_sources.csv", newline="", encoding="utf-8") as f:
    sources = [r for r in csv.DictReader(f)]
for r in sources:
    r["enabled"] = r["enabled"].strip().lower() == "true"
(spark.createDataFrame(sources, "brand string, segment string, url string, page_type string, state string, enabled boolean, notes string")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{B}.dim_vehicle_sources"))
spark.sql(f"COMMENT ON TABLE {B}.dim_vehicle_sources IS 'Car brand pages checked weekly for advertised prices (seed: data/vehicle_sources.csv). enabled = false rows are not crawled; notes say why.'")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {B}.vehicle_offers_history (
  crawl_id STRING, crawl_ts TIMESTAMP, brand STRING, page_type STRING, source_url STRING, page_url STRING,
  fetch_status STRING, http_status INT, page_chars INT, prices_in_text INT,
  make STRING, model STRING, variant STRING, fuel STRING, price DOUBLE, price_text STRING, price_type STRING,
  expiry DATE, terms STRING, accepted BOOLEAN, reason STRING, llm_endpoint STRING)
COMMENT 'Every weekly car-price check, accepted or not. accepted = the model-extracted price appears verbatim in the page text. fetch_status: readable, blocked_robots, blocked_http, http_error, js_no_prices, error, skipped_disabled.'
""")

# COMMAND ----------
# MAGIC %md ## 2. Fetch pages politely (`sources.vehicle_pages`: honest user agent, robots.txt, 2 s delay, 1 level of links)

# COMMAND ----------
if SOURCE_MODE == "volume":
    # Pages fetched on a laptop by scripts/fetch_sources.py (Free Edition can't reach these sites).
    crawled_at, pages = load_vehicle_pages(f"/Volumes/{CATALOG}/{BRONZE}/raw_sources")
    CRAWL_TS = datetime.datetime.fromisoformat(crawled_at)
    CRAWL_ID = CRAWL_TS.strftime("%Y%m%dT%H%M%SZ")
    RAW_DIR = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources/vehicle_offers/{CRAWL_ID}"
    print(f"Volume mode: {len(pages)} pages fetched {crawled_at}")
else:
    pages = vehicle_pages(sources, include_disabled=INCLUDE_DISABLED)

os.makedirs(RAW_DIR, exist_ok=True)
for p in pages:
    if p.get("text"):
        with open(f"{RAW_DIR}/{hashlib.sha1(p['page_url'].encode()).hexdigest()[:16]}.txt", "w", encoding="utf-8") as f:
            f.write(p["page_url"] + "\n\n" + p["text"])
print(f"{len(pages)} pages; raw text in {RAW_DIR}")

# COMMAND ----------
# MAGIC %md ## 3. Extract prices with `ai_query`, then verify against the page text

# COMMAND ----------
PROMPT = """You read Australian new-car web pages. List EVERY new-car price shown in the page text below.
Return ONLY a JSON array (no prose). Each item:
{"make": str, "model": str, "variant": str or null, "fuel": "petrol"|"diesel"|"hybrid"|"plug-in hybrid"|"electric",
 "price": number, "price_text": the price exactly as written on the page (e.g. "$19,990"),
 "price_type": "drive_away" (includes on-road costs: rego, CTP, stamp duty) or "list" (before on-road costs / MSRP / RRP),
 "expiry": "YYYY-MM-DD" if the page states when the offer ends, else null (if the page gives only a day and month, use the
           year stated in the terms, else the next such date on or after {today}),
 "terms": the offer conditions quoted from the page, max 200 characters, or null}
Rules: only prices that appear in the text; never estimate; skip finance repayments, weekly prices, deposits, accessories and
used cars. If there are no new-car prices, return [].
Page URL: {url}
Page text:
{text}"""

readable = [p for p in pages if p["fetch_status"] == "readable"]
rows_in = [(i, PROMPT.replace("{today}", CRAWL_TS.date().isoformat()).replace("{url}", p["page_url"]).replace("{text}", p["text"][:MAX_CHARS])) for i, p in enumerate(readable)]
responses, used_endpoint = {}, None
if rows_in:
    spark.createDataFrame(rows_in, "page_idx int, prompt string").createOrReplaceTempView("vehicle_offer_prompts")
    for endpoint in ENDPOINTS:
        try:
            out = spark.sql(f"""
                SELECT page_idx, ai_query('{endpoint}', prompt,
                                          modelParameters => named_struct('max_tokens', 8000, 'temperature', 0.0)) AS response
                FROM vehicle_offer_prompts""").collect()
            responses, used_endpoint = {r.page_idx: r.response for r in out}, endpoint
            break
        except Exception as error:
            print(f"ai_query with {endpoint} failed: {str(error)[:200]}")
    print(f"Extraction model: {used_endpoint or 'none available (car prices fall back to list price + SA on-road)'}")

def parse_items(text):
    if not text:
        return None
    m = re.search(r"\[.*\]", text, re.S)
    try:
        items = json.loads(m.group(0)) if m else None
    except Exception:
        return None
    return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else None


def verbatim(price, price_text, page_text):
    """True if the price appears in the page exactly (as $19,990, 19,990 or 19990)."""
    if price is None:
        return False
    whole = f"{float(price):,.0f}"
    candidates = {whole, whole.replace(",", "")}
    if price_text:
        candidates.add(price_text.strip())
    return any(c and c in page_text for c in candidates)


MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"]


def as_date(s, page_text):
    """Model-extracted expiry, checked against the page: if the page doesn't show that year with the date (e.g. "Offer ends
    31 December"), the year was guessed, so use the next occurrence of that day and month on or after the crawl date."""
    try:
        d = datetime.date.fromisoformat(str(s)[:10]) if s else None
    except ValueError:
        return None
    if d is None:
        return None
    text = page_text.lower()
    month = MONTHS[d.month - 1]
    year_shown = any(f in text for f in (f"{d.day} {month} {d.year}", f"{d.day} {month[:3]} {d.year}",
                                          f"{d.day:02d}/{d.month:02d}/{d.year}", f"{d.day}/{d.month}/{d.year}", d.isoformat()))
    if not year_shown:
        crawl_day = CRAWL_TS.date()
        d = d.replace(year=crawl_day.year)
        if d < crawl_day:
            d = d.replace(year=crawl_day.year + 1)
    return d


records = []
base = lambda p: dict(crawl_id=CRAWL_ID, crawl_ts=CRAWL_TS, brand=p["brand"], page_type=p["page_type"], source_url=p["source_url"],
                      page_url=p["page_url"], fetch_status=p["fetch_status"], http_status=p.get("http_status"),
                      page_chars=len(p.get("text", "")), prices_in_text=len(PRICE_RE.findall(p.get("text", ""))),
                      make=None, model=None, variant=None, fuel=None, price=None, price_text=None, price_type=None,
                      expiry=None, terms=None, accepted=False, reason=None, llm_endpoint=None)
reasons = {"blocked_robots": "robots.txt disallows this page", "blocked_http": "site refused the request",
           "http_error": "page not found or server error", "js_no_prices": "no prices in the HTML (rendered by JavaScript)",
           "error": "request failed", "skipped_disabled": "disabled in vehicle_sources.csv"}
for p in pages:
    if p["fetch_status"] != "readable":
        records.append({**base(p), "reason": reasons[p["fetch_status"]] + (f": {p['note']}" if p.get("note") else "")})
for i, p in enumerate(readable):
    items = parse_items(responses.get(i))
    if items is None:
        records.append({**base(p), "llm_endpoint": used_endpoint,
                        "reason": "model output was not a JSON array" if used_endpoint else "no foundation model endpoint available"})
        continue
    if not items:
        records.append({**base(p), "llm_endpoint": used_endpoint, "reason": "no new-car prices found on the page"})
    for it in items:
        try:
            price = float(str(it.get("price")).replace(",", "").replace("$", "")) if it.get("price") is not None else None
        except ValueError:
            price = None
        ok = verbatim(price, it.get("price_text"), p["text"])
        ptype = it.get("price_type") if it.get("price_type") in ("drive_away", "list") else None
        reason = ("accepted" if ok and ptype and it.get("make") and it.get("model")
                  else "price not found verbatim in page text" if not ok
                  else "missing make, model or price_type")
        records.append({**base(p), "llm_endpoint": used_endpoint,
                        "make": (it.get("make") or "").strip() or None, "model": (it.get("model") or "").strip() or None,
                        "variant": (it.get("variant") or None), "fuel": (it.get("fuel") or "").lower() or None,
                        "price": price, "price_text": it.get("price_text"), "price_type": ptype,
                        "expiry": as_date(it.get("expiry"), p["text"]), "terms": (it.get("terms") or None) and str(it.get("terms"))[:300],
                        "accepted": reason == "accepted", "reason": reason})

schema = spark.table(f"{B}.vehicle_offers_history").schema
# Re-running on the same uploaded pages (volume mode) replaces that crawl instead of duplicating it.
spark.sql(f"DELETE FROM {B}.vehicle_offers_history WHERE crawl_id = '{CRAWL_ID}'")
spark.createDataFrame(records, schema).write.mode("append").saveAsTable(f"{B}.vehicle_offers_history")
print(f"{sum(r['accepted'] for r in records)} accepted of {len(records)} rows")

# COMMAND ----------
# MAGIC %md ## Checks: this crawl, per brand

# COMMAND ----------
display(spark.sql(f"""
SELECT brand, source_url,
       count(DISTINCT page_url) AS pages,
       concat_ws(', ', collect_set(fetch_status)) AS fetch_status,
       sum(CASE WHEN accepted THEN 1 ELSE 0 END) AS accepted_rows,
       sum(CASE WHEN NOT accepted AND price IS NOT NULL THEN 1 ELSE 0 END) AS rejected_rows
FROM {B}.vehicle_offers_history WHERE crawl_id = '{CRAWL_ID}'
GROUP BY brand, source_url ORDER BY brand, source_url"""))
display(spark.sql(f"""
SELECT make, model, variant, fuel, price, price_type, expiry, page_url
FROM {B}.vehicle_offers_history WHERE crawl_id = '{CRAWL_ID}' AND accepted
ORDER BY fuel, price"""))

# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - live SA grid feed (AEMO NEMWeb)
# MAGIC Incrementally lands three public AEMO feeds and builds the SA grid gold tables.
# MAGIC
# MAGIC | Feed | NEMWeb folder | Grain | History kept by AEMO in `Current` |
# MAGIC |---|---|---|---|
# MAGIC | Daily regional prices + demand (`DREGION`) | `Reports/Current/Public_Prices` | 5 min | ~60 days |
# MAGIC | Dispatch prices + demand (`DISPATCH.PRICE`, `DISPATCH.REGIONSUM`) | `Reports/Current/DispatchIS_Reports` | 5 min | ~2 days (fills today) |
# MAGIC | Rooftop PV actuals (`ROOFTOP.ACTUAL`) | `Reports/Current/ROOFTOP_PV/ACTUAL` | 30 min | ~14 days |
# MAGIC
# MAGIC Every file name is recorded in `bronze.aemo_files_ingested`, so each run only downloads new files.
# MAGIC NEM timestamps are market time (AEST, UTC+10, no daylight saving). Gold adds Adelaide local time.

# COMMAND ----------
import datetime
import io
import os
import re
import time
import urllib.request
import zipfile

from pyspark.sql import functions as F

try:
    dbutils.widgets.text("catalog", "")
    dbutils.widgets.text("schema_prefix", "")
    CATALOG = dbutils.widgets.get("catalog").strip()
    PREFIX = dbutils.widgets.get("schema_prefix").strip()
except Exception:
    CATALOG, PREFIX = "", ""
if not CATALOG:
    raise ValueError("Set the 'catalog' parameter to an existing Unity Catalog catalog.")
# Schema names: bronze/silver/gold, optionally prefixed (e.g. 'gd_' -> gd_bronze) to share a catalog safely.
BRONZE, SILVER, GOLD_SCHEMA = f"{PREFIX}bronze", f"{PREFIX}silver", f"{PREFIX}gold"

try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    SOURCE_MODE = "download"
# Volume mode (e.g. Free Edition): read the zips scripts/fetch_sources.py uploaded instead of calling NEMWeb.
AEMO_VOL = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources/aemo"
BASE = "https://nemweb.com.au/Reports/Current"
FEEDS = {
    "public_prices": f"{BASE}/Public_Prices/",
    "dispatch_is": f"{BASE}/DispatchIS_Reports/",
    "rooftop_pv": f"{BASE}/ROOFTOP_PV/ACTUAL/",
}
SOURCE = "AEMO NEMWeb; {feed}; {url}"
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc)

spark.sql(f"""
CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{BRONZE}`.aemo_files_ingested (
  feed STRING, file_name STRING, ingested_at TIMESTAMP)
COMMENT 'AEMO NEMWeb files already landed by 10_aemo_grid_ingest (incremental watermark).'
""")


# NEMWeb's firewall rejects non-browser user agents and request bursts from cloud IP ranges (HTTP 403),
# so downloads are sequential, paced, capped per run, and back off on errors.
HEADERS = {"User-Agent": "Mozilla/5.0"}
MAX_FILES_PER_RUN = 400
PAUSE_SECONDS = 0.3


def http_get(url, timeout=120, attempts=4):
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except Exception:
            if attempt == attempts - 1:
                raise
            time.sleep(5 * 2 ** attempt)


def list_zips(url):
    if SOURCE_MODE == "volume":
        feed = next(f for f, u in FEEDS.items() if u == url)
        folder = f"{AEMO_VOL}/{feed}"
        return sorted(n for n in os.listdir(folder) if n.lower().endswith(".zip")) if os.path.isdir(folder) else []
    html = http_get(url).decode("utf-8", "ignore")
    return sorted(set(re.findall(r'([A-Z0-9_]+\.zip)', html, flags=re.I)))


def get_file(feed, name):
    if SOURCE_MODE == "volume":
        return open(f"{AEMO_VOL}/{feed}/{name}", "rb").read()
    return http_get(FEEDS[feed] + name)


def parse_aemo_csv(content, wanted):
    """Parse an AEMO MMS CSV. `wanted` is a set of (report, subtype) pairs.
    Returns {(report, subtype): [dict, ...]}. 'I' rows carry headers, 'D' rows carry data."""
    headers, out = {}, {key: [] for key in wanted}
    for line in content.decode("utf-8", "ignore").splitlines():
        row = line.rstrip("\r").split(",")
        if len(row) < 4 or row[0] not in ("I", "D"):
            continue
        key = (row[1], row[2])
        if key not in wanted:
            continue
        if row[0] == "I":
            headers[(key, row[3])] = row[4:]
        else:
            columns = headers.get((key, row[3]))
            if columns:
                out[key].append(dict(zip(columns, (v.strip('"') for v in row[4:]))))
    return out


def read_zip(content):
    """Yield the bytes of every CSV in a zip (AEMO zips hold one CSV each)."""
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        for name in archive.namelist():
            if name.lower().endswith(".csv"):
                yield archive.read(name)


# COMMAND ----------
# MAGIC %md ## Work out which files are new

# COMMAND ----------
already = {
    (r.feed, r.file_name)
    for r in spark.table(f"`{CATALOG}`.`{BRONZE}`.aemo_files_ingested").collect()
}
todo = {}
for feed, url in FEEDS.items():
    names = list_zips(url)
    if feed == "rooftop_pv":
        # Metered MEASUREMENT only; SATELLITE is a modelled estimate of the same thing.
        names = [n for n in names if "ROOFTOP_PV_ACTUAL_MEASUREMENT" in n.upper()]
    todo[feed] = [n for n in names if (feed, n) not in already]
    print(f"{feed}: {len(names)} on NEMWeb, {len(todo[feed])} new")

# Public_Prices (one file per day) holds history up to yesterday, so DispatchIS is only needed
# for intervals after the newest daily file. File names carry the interval timestamp.
if todo["dispatch_is"]:
    newest_day = max([n for n in list_zips(FEEDS["public_prices"])], default="")[14:22]  # PUBLIC_PRICES_YYYYMMDD...
    todo["dispatch_is"] = [n for n in todo["dispatch_is"] if n[18:26] > newest_day]  # PUBLIC_DISPATCHIS_YYYYMMDD...

# Most recent files first, so a capped run always brings "now" up to date.
jobs = [(feed, name) for feed in ("dispatch_is", "public_prices", "rooftop_pv")
        for name in sorted(todo[feed], reverse=True)][:MAX_FILES_PER_RUN]
downloads, failed = [], []
for feed, name in jobs:
    try:
        downloads.append((feed, name, get_file(feed, name)))
    except Exception as error:
        failed.append((feed, name, repr(error)[:120]))
    if SOURCE_MODE == "download":
        time.sleep(PAUSE_SECONDS)
print(f"downloaded {len(downloads)} files, {len(failed)} failed (retried next run)")
for f in failed[:10]:
    print("  failed:", f)
if jobs and not downloads:
    raise RuntimeError(f"Every NEMWeb download failed; first error: {failed[0]}")

# COMMAND ----------
# MAGIC %md ## BRONZE - parse and append

# COMMAND ----------
price_rows, pv_rows, files_done = [], [], []
for feed, name, content in downloads:
    for csv_bytes in read_zip(content):
        if feed == "public_prices":
            parsed = parse_aemo_csv(csv_bytes, {("DREGION", "")})
            for r in parsed[("DREGION", "")]:
                price_rows.append((r["SETTLEMENTDATE"], r["REGIONID"], r["INTERVENTION"], r["RRP"],
                                   r.get("TOTALDEMAND"), r.get("LASTCHANGED"), feed, name))
        elif feed == "dispatch_is":
            parsed = parse_aemo_csv(csv_bytes, {("DISPATCH", "PRICE"), ("DISPATCH", "REGIONSUM")})
            demand = {(r["SETTLEMENTDATE"], r["REGIONID"], r["INTERVENTION"]): r.get("TOTALDEMAND")
                      for r in parsed[("DISPATCH", "REGIONSUM")]}
            for r in parsed[("DISPATCH", "PRICE")]:
                key = (r["SETTLEMENTDATE"], r["REGIONID"], r["INTERVENTION"])
                price_rows.append((r["SETTLEMENTDATE"], r["REGIONID"], r["INTERVENTION"], r["RRP"],
                                   demand.get(key), r.get("LASTCHANGED"), feed, name))
        else:
            parsed = parse_aemo_csv(csv_bytes, {("ROOFTOP", "ACTUAL")})
            for r in parsed[("ROOFTOP", "ACTUAL")]:
                pv_rows.append((r["INTERVAL_DATETIME"], r["REGIONID"], r["POWER"], r.get("QI"),
                                r["TYPE"], r.get("LASTCHANGED"), feed, name))
    files_done.append((feed, name, INGESTED_AT))

ts = lambda c: F.to_timestamp(F.col(c), "yyyy/MM/dd HH:mm:ss")
if price_rows:
    prices = (spark.createDataFrame(price_rows, "settlementdate string, region_id string, intervention string, "
                                    "rrp string, total_demand_mw string, lastchanged string, feed string, source_file string")
              .select(ts("settlementdate").alias("settlement_ts_nem"), "region_id",
                      F.col("intervention").cast("int").alias("intervention"),
                      F.col("rrp").cast("double").alias("rrp_per_mwh"),
                      F.col("total_demand_mw").cast("double").alias("total_demand_mw"),
                      ts("lastchanged").alias("lastchanged"), "feed", "source_file")
              .withColumn("_source", F.concat(F.lit("AEMO NEMWeb; "), F.col("feed"), F.lit("; " + BASE)))
              .withColumn("_ingested_at", F.lit(INGESTED_AT)))
    prices.write.mode("append").option("mergeSchema", "true").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.aemo_region_price_5min")
if pv_rows:
    pv = (spark.createDataFrame(pv_rows, "interval_datetime string, region_id string, power_mw string, qi string, "
                                "pv_type string, lastchanged string, feed string, source_file string")
          .select(ts("interval_datetime").alias("interval_ts_nem"), "region_id",
                  F.col("power_mw").cast("double").alias("rooftop_pv_mw"),
                  F.col("qi").cast("double").alias("quality_indicator"), "pv_type",
                  ts("lastchanged").alias("lastchanged"), "feed", "source_file")
          .withColumn("_source", F.lit("AEMO NEMWeb; rooftop_pv; " + FEEDS["rooftop_pv"]))
          .withColumn("_ingested_at", F.lit(INGESTED_AT)))
    pv.write.mode("append").option("mergeSchema", "true").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.aemo_rooftop_pv_30min")
if files_done:
    (spark.createDataFrame(files_done, "feed string, file_name string, ingested_at timestamp")
     .write.mode("append").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.aemo_files_ingested"))
print("price rows:", len(price_rows), "| rooftop rows:", len(pv_rows))

# COMMAND ----------
# MAGIC %md ## SILVER - one row per SA interval
# MAGIC Prices: intervention = 0 only; the latest `lastchanged` wins when a file revises an interval
# MAGIC (Public_Prices carries two record versions; DispatchIS overlaps the last day).
# MAGIC Rooftop PV: metered MEASUREMENT preferred over modelled SATELLITE.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.sa_grid_price_5min
COMMENT 'SA1 5-minute wholesale price and operational demand from AEMO NEMWeb, de-duplicated (intervention 0, latest revision).'
AS SELECT settlement_ts_nem, rrp_per_mwh, total_demand_mw
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY settlement_ts_nem
            ORDER BY lastchanged DESC NULLS LAST, total_demand_mw IS NULL, feed DESC) AS rn
  FROM `{CATALOG}`.`{BRONZE}`.aemo_region_price_5min
  WHERE region_id = 'SA1' AND intervention = 0)
WHERE rn = 1
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.sa_rooftop_pv_30min
COMMENT 'SA1 rooftop PV generation (MW) per 30-minute interval from AEMO NEMWeb; MEASUREMENT preferred over SATELLITE.'
AS SELECT interval_ts_nem, rooftop_pv_mw, pv_type
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY interval_ts_nem
            ORDER BY pv_type = 'MEASUREMENT' DESC, lastchanged DESC NULLS LAST) AS rn
  FROM `{CATALOG}`.`{BRONZE}`.aemo_rooftop_pv_30min
  WHERE region_id = 'SA1')
WHERE rn = 1
""")

# COMMAND ----------
# MAGIC %md ## GOLD - SA grid at 5 minutes, per day, and right now
# MAGIC `rooftop_share_of_underlying_demand` = rooftop PV / (operational demand + rooftop PV).
# MAGIC Operational demand excludes rooftop solar, so adding it back approximates what SA homes and businesses used.
# MAGIC AEMO's rooftop interval timestamp marks the END of each 30-minute period.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_5min
COMMENT 'South Australian grid every 5 minutes: wholesale price, operational demand, rooftop solar and its share of underlying demand. Source: AEMO NEMWeb (public).'
AS SELECT
  p.settlement_ts_nem,
  from_utc_timestamp(to_utc_timestamp(p.settlement_ts_nem, 'Australia/Brisbane'), 'Australia/Adelaide') AS settlement_ts_adelaide,
  p.rrp_per_mwh,
  p.rrp_per_mwh < 0                                   AS is_negative_price,
  p.total_demand_mw                                   AS operational_demand_mw,
  pv.rooftop_pv_mw,
  ROUND(pv.rooftop_pv_mw / NULLIF(p.total_demand_mw + pv.rooftop_pv_mw, 0), 3) AS rooftop_share_of_underlying_demand
FROM `{CATALOG}`.`{SILVER}`.sa_grid_price_5min p
LEFT JOIN `{CATALOG}`.`{SILVER}`.sa_rooftop_pv_30min pv
  ON pv.interval_ts_nem = timestampadd(MINUTE, CAST(30 * CEIL(minute(p.settlement_ts_nem) / 30.0) - minute(p.settlement_ts_nem) AS INT), p.settlement_ts_nem)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_daily
COMMENT 'South Australian grid per Adelaide calendar day: negative-price hours, prices, minimum demand, rooftop solar peak. Source: AEMO NEMWeb (public).'
AS SELECT
  to_date(settlement_ts_adelaide)                                           AS day_adelaide,
  COUNT(*)                                                                  AS intervals,
  COUNT_IF(is_negative_price)                                               AS negative_price_intervals,
  ROUND(COUNT_IF(is_negative_price) * 5 / 60.0, 1)                          AS negative_price_hours,
  ROUND(MIN(rrp_per_mwh), 2)                                                AS min_price_per_mwh,
  ROUND(AVG(rrp_per_mwh), 2)                                                AS avg_price_per_mwh,
  ROUND(AVG(CASE WHEN hour(settlement_ts_adelaide) BETWEEN 11 AND 15 THEN rrp_per_mwh END), 2) AS midday_avg_price_per_mwh,
  ROUND(AVG(CASE WHEN hour(settlement_ts_adelaide) BETWEEN 17 AND 21 THEN rrp_per_mwh END), 2) AS evening_avg_price_per_mwh,
  ROUND(MIN(operational_demand_mw), 0)                                      AS min_operational_demand_mw,
  ROUND(MAX(rooftop_pv_mw), 0)                                              AS peak_rooftop_pv_mw,
  MAX(rooftop_share_of_underlying_demand)                                   AS peak_rooftop_share
FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_5min
GROUP BY 1
""")

spark.sql(f"""
CREATE OR REPLACE VIEW `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_now
COMMENT 'Latest 5-minute SA price, the latest published rooftop PV reading (it lags the price by ~20-30 min), and today''s negative-price hours so far. A rooftop share above 1 means rooftop solar exceeded what SA used from the grid plus rooftop (operational demand went negative).'
AS WITH p AS (SELECT * FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_5min ORDER BY settlement_ts_nem DESC LIMIT 1),
     pv AS (SELECT settlement_ts_adelaide AS rooftop_ts_adelaide, rooftop_pv_mw, rooftop_share_of_underlying_demand
            FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_5min WHERE rooftop_pv_mw IS NOT NULL ORDER BY settlement_ts_nem DESC LIMIT 1)
SELECT p.settlement_ts_nem, p.settlement_ts_adelaide, p.rrp_per_mwh, p.is_negative_price, p.operational_demand_mw,
       pv.rooftop_pv_mw, pv.rooftop_share_of_underlying_demand, pv.rooftop_ts_adelaide,
       d.negative_price_hours AS negative_price_hours_today
FROM p CROSS JOIN pv
JOIN `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_daily d ON d.day_adelaide = to_date(p.settlement_ts_adelaide)
""")

# COMMAND ----------
# MAGIC %md ## Checks

# COMMAND ----------
display(spark.sql(f"""
SELECT MIN(settlement_ts_adelaide) first_interval, MAX(settlement_ts_adelaide) last_interval, COUNT(*) intervals,
       COUNT(rooftop_pv_mw) intervals_with_pv
FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_5min"""))
display(spark.table(f"`{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_now"))
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_grid_daily ORDER BY day_adelaide DESC LIMIT 14"))

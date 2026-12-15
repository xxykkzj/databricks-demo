# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - solar and battery measures people can read
# MAGIC "0.54 solar installs per home" means nothing to an audience. This notebook adds measures that do:
# MAGIC
# MAGIC | Measure | Meaning |
# MAGIC |---|---|
# MAGIC | `pct_homes_with_solar_est` | Estimated share of homes with rooftop solar (CER systems since 2001 ÷ Census homes, capped at 100%) |
# MAGIC | `avg_solar_system_kw` / `avg_new_solar_system_kw` | Average system size, all systems since 2011 / systems installed in the last 12 months |
# MAGIC | `batteries_per_1000_homes` | Home batteries installed since the Cheaper Home Batteries Program began (1 July 2025) |
# MAGIC | `batteries_per_100_solar_homes` | Of every 100 homes with solar, how many added a battery |
# MAGIC | `avg_battery_kwh` | Average usable battery capacity |
# MAGIC
# MAGIC Sources (Clean Energy Regulator, monthly, public): SGU-Solar installations 2001–2010, SGU-Battery installations and usable capacity
# MAGIC (program data from July 2025). The 2011+ solar series is already in `bronze.cer_solar_postcode`.
# MAGIC
# MAGIC **Estimate caveat:** CER counts every system that claimed certificates, including upgrades and replacements, and 2026 systems are
# MAGIC divided by Census homes (2021 today). So the share of homes with solar is an upper-bound estimate; growth estates (new homes since that Census) exceed 100%
# MAGIC and are flagged `solar_estimate_unreliable`.

# COMMAND ----------
import csv
import datetime
import io
import os
import urllib.request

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

VOL = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources/cer"
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc)
try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    SOURCE_MODE = "download"

from sources import CER_EXTRA, cer_extra, read_abs_release

CER = "https://cer.gov.au/document/"

ROOT = os.path.dirname(VOL)   # the raw_sources volume root (sources.py layout)
CY = read_abs_release(ROOT)["census_year"]   # Census year of the home counts (labels only)
if SOURCE_MODE == "volume":
    raw = {}
    for key, slug in CER_EXTRA.items():
        path = f"{VOL}/{slug}.csv"
        if not os.path.exists(path):
            raise RuntimeError(f"{path} not found. Run scripts/fetch_sources.py and upload the folder (see README).")
        raw[key] = open(path, "rb").read().decode("utf-8-sig")
else:
    raw = cer_extra(ROOT)

# COMMAND ----------
# MAGIC %md ## BRONZE - unpivot the monthly columns
# MAGIC CER files are wide: one row per postcode, one column per month (`Jul 2025 - Installation Quantity`), plus a total column on
# MAGIC some files. Numbers carry thousands separators inside quotes (`"1,131.495"`).

# COMMAND ----------
def to_number(text):
    text = (text or "").replace(",", "").strip()
    return float(text) if text else 0.0


def unpivot(text):
    reader = csv.reader(io.StringIO(text))
    header = next(reader)
    month_cols = [(i, datetime.datetime.strptime(h.split(" - ")[0].strip(), "%b %Y").date())
                  for i, h in enumerate(header) if i > 0 and not h.lower().startswith("total")]
    for row in reader:
        if not row or not row[0].strip().isdigit():
            continue
        for i, month in month_cols:
            if i < len(row):
                yield row[0].strip().zfill(4), month, to_number(row[i])


def lineage(df, slug):
    return (df.withColumn("_source", F.lit(f"Clean Energy Regulator; current release; {CER}{slug}"))
              .withColumn("_ingested_at", F.lit(INGESTED_AT)))


pre = spark.createDataFrame(list(unpivot(raw["solar_installs_2001_2010"])), "postcode string, install_month date, installations double")
pre = lineage(pre.withColumn("installations", F.col("installations").cast("bigint")), CER_EXTRA["solar_installs_2001_2010"])
pre.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.cer_solar_postcode_2001_2010")

batt_n = spark.createDataFrame(list(unpivot(raw["battery_installs"])), "postcode string, install_month date, installations double")
batt_k = spark.createDataFrame(list(unpivot(raw["battery_kwh"])), "postcode string, install_month date, usable_kwh double")
batt = lineage(batt_n.join(batt_k, ["postcode", "install_month"], "full")
               .withColumn("installations", F.coalesce("installations", F.lit(0.0)).cast("bigint"))
               .withColumn("usable_kwh", F.coalesce("usable_kwh", F.lit(0.0))),
               CER_EXTRA["battery_installs"] + " + " + CER_EXTRA["battery_kwh"])
batt.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.cer_battery_postcode")

for t in ("cer_solar_postcode_2001_2010", "cer_battery_postcode"):
    print(t, spark.table(f"`{CATALOG}`.`{BRONZE}`.{t}").count())

# COMMAND ----------
# MAGIC %md ## GOLD - one row per Adelaide POA

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_solar_battery
COMMENT 'Plain-language rooftop solar and home battery measures per Adelaide POA. Sources: CER small-scale installations by postcode (solar 2001 to latest month; batteries since the Cheaper Home Batteries Program began 1 July 2025), ABS {CY} Census homes. Share of homes with solar is an upper-bound estimate (upgrades and replacements also count; {CY} home counts).'
AS
WITH solar AS (
  SELECT postcode AS poa_code,
         SUM(installations) AS systems_2011_on,
         SUM(capacity_kw) AS kw_2011_on,
         SUM(CASE WHEN install_month > add_months((SELECT MAX(install_month) FROM `{CATALOG}`.`{BRONZE}`.cer_solar_postcode), -12)
                  THEN installations END) AS systems_last_12m,
         SUM(CASE WHEN install_month > add_months((SELECT MAX(install_month) FROM `{CATALOG}`.`{BRONZE}`.cer_solar_postcode), -12)
                  THEN capacity_kw END) AS kw_last_12m
  FROM `{CATALOG}`.`{BRONZE}`.cer_solar_postcode GROUP BY postcode),
pre AS (SELECT postcode AS poa_code, SUM(installations) AS systems_pre_2011
        FROM `{CATALOG}`.`{BRONZE}`.cer_solar_postcode_2001_2010 GROUP BY postcode),
batt AS (SELECT postcode AS poa_code, SUM(installations) AS batteries, SUM(usable_kwh) AS battery_kwh,
                MIN(install_month) AS first_month, MAX(install_month) AS latest_month
         FROM `{CATALOG}`.`{BRONZE}`.cer_battery_postcode GROUP BY postcode),
base AS (
  SELECT g.poa_code, g.suburb_label, g.occupied_dwellings, g.seifa_score,
         COALESCE(p.systems_pre_2011, 0) + COALESCE(s.systems_2011_on, 0) AS solar_systems_total,
         s.kw_2011_on, s.systems_2011_on, s.systems_last_12m, s.kw_last_12m,
         COALESCE(b.batteries, 0) AS batteries, COALESCE(b.battery_kwh, 0) AS battery_kwh
  FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_energy_equity g
  LEFT JOIN solar s USING (poa_code) LEFT JOIN pre p USING (poa_code) LEFT JOIN batt b USING (poa_code))
SELECT
  poa_code, suburb_label, occupied_dwellings, seifa_score,
  solar_systems_total,
  ROUND(100 * LEAST(solar_systems_total, occupied_dwellings) / occupied_dwellings, 1)         AS pct_homes_with_solar_est,
  GREATEST(occupied_dwellings - solar_systems_total, 0)                                       AS homes_without_solar_est,
  solar_systems_total > occupied_dwellings                                                    AS solar_estimate_unreliable,
  ROUND(kw_2011_on / NULLIF(systems_2011_on, 0), 1)                                           AS avg_solar_system_kw,
  ROUND(kw_last_12m / NULLIF(systems_last_12m, 0), 1)                                         AS avg_new_solar_system_kw,
  ROUND(kw_2011_on / occupied_dwellings, 2)                                                   AS solar_kw_per_home,
  batteries,
  ROUND(1000 * batteries / occupied_dwellings, 1)                                             AS batteries_per_1000_homes,
  ROUND(100 * batteries / NULLIF(LEAST(solar_systems_total, occupied_dwellings), 0), 1)       AS batteries_per_100_solar_homes,
  ROUND(battery_kwh / NULLIF(batteries, 0), 1)                                                AS avg_battery_kwh,
  ROUND(battery_kwh, 0)                                                                       AS battery_kwh_total
FROM base
""")

comments = {
    "pct_homes_with_solar_est": f"Estimated % of homes with rooftop solar: CER solar systems since 2001 / {CY} Census occupied homes, capped at 100. Upper bound (upgrades and replacements also count).",
    "homes_without_solar_est": f"Estimated homes without rooftop solar ({CY} Census homes minus CER systems, floored at 0).",
    "solar_estimate_unreliable": f"TRUE when CER systems exceed {CY} Census homes, usually a growth estate built after that Census. Exclude from solar rankings.",
    "solar_systems_total": "CER small-scale solar systems installed since April 2001.",
    "avg_solar_system_kw": "Average rated size (kW) of solar systems installed since January 2011.",
    "avg_new_solar_system_kw": "Average rated size (kW) of solar systems installed in the latest 12 reported months.",
    "solar_kw_per_home": f"Rooftop solar capacity installed since 2011 (kW) per {CY} Census home.",
    "batteries": "Home batteries installed since 1 July 2025 (Cheaper Home Batteries Program, CER).",
    "batteries_per_1000_homes": "Home batteries installed since 1 July 2025 per 1,000 occupied homes.",
    "batteries_per_100_solar_homes": "Home batteries since 1 July 2025 per 100 homes estimated to have solar.",
    "avg_battery_kwh": "Average usable capacity (kWh) of batteries installed since 1 July 2025.",
    "battery_kwh_total": "Total usable home-battery capacity (kWh) installed since 1 July 2025.",
}
for col, text in comments.items():
    spark.sql(f"ALTER TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_solar_battery ALTER COLUMN {col} COMMENT '{text}'")

# COMMAND ----------
# MAGIC %md ## Checks - the energy ladder by SEIFA quintile (home-weighted)

# COMMAND ----------
display(spark.sql(f"""
WITH q AS (SELECT *, NTILE(5) OVER (ORDER BY seifa_score) AS quintile FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_solar_battery)
SELECT quintile, SUM(occupied_dwellings) homes,
       ROUND(100 * SUM(LEAST(solar_systems_total, occupied_dwellings)) / SUM(occupied_dwellings), 0) AS pct_homes_with_solar_est,
       ROUND(1000 * SUM(batteries) / SUM(occupied_dwellings), 1) AS batteries_per_1000_homes,
       ROUND(SUM(battery_kwh_total) / SUM(batteries), 1) AS avg_battery_kwh
FROM q GROUP BY quintile ORDER BY quintile"""))
display(spark.sql(f"SELECT * FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_solar_battery WHERE poa_code IN ('5112','5066','5120') ORDER BY poa_code"))

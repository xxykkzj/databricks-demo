# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - fuel, emissions and the economics of switching
# MAGIC
# MAGIC Answers three questions with public data:
# MAGIC 1. **How much petrol do Adelaide's EVs already avoid**, against SA's monthly fuel sales and Australia's fuel-import cover?
# MAGIC 2. **What does petrol cost each suburb's households**, and what share of income is that?
# MAGIC 3. **What does switching save** for a household that buys one of today's cheapest EVs, depending on where it can charge?
# MAGIC
# MAGIC | Feed | Publisher | Refresh |
# MAGIC |---|---|---|
# MAGIC | Weekly Adelaide ULP + diesel pump prices (52 weeks, MotorMouth data) | Australian Institute of Petroleum | Weekly (Mondays) |
# MAGIC | Australian Petroleum Statistics: sales by state, import cover | DCCEEW (official mirror on data.gov.au) | Monthly |
# MAGIC | Passenger vehicles by postcode and fuel type | BITRE (already in `bronze.bitre_vehicles_poa`) | Annual |
# MAGIC | Assumptions, tariffs, car prices | Curated in this notebook, each with source URL and date checked | Quarterly review |
# MAGIC
# MAGIC SA's live station-level feed (SAFPIS) needs data-publisher registration. When a token is stored as secret
# MAGIC `green_divide/safpis_token`, a later step can replace the weekly AIP average with live prices.

# COMMAND ----------
# MAGIC %pip install openpyxl==3.1.5 --quiet

# COMMAND ----------
import datetime
import io
import json
import math
import os
import re
import urllib.request

import pandas as pd
from pyspark.sql import functions as F

try:
    dbutils.widgets.text("catalog", "")
    dbutils.widgets.text("schema_prefix", "")
    dbutils.widgets.text("data_dir", "")
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    CATALOG = dbutils.widgets.get("catalog").strip()
    PREFIX = dbutils.widgets.get("schema_prefix").strip()
    DATA_DIR = dbutils.widgets.get("data_dir").strip()
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    CATALOG, PREFIX, DATA_DIR, SOURCE_MODE = "", "", "", "download"
if not CATALOG:
    raise ValueError("Set the 'catalog' parameter to an existing Unity Catalog catalog.")
# Schema names: bronze/silver/gold, optionally prefixed (e.g. 'gd_' -> gd_bronze) to share a catalog safely.
BRONZE, SILVER, GOLD_SCHEMA = f"{PREFIX}bronze", f"{PREFIX}silver", f"{PREFIX}gold"

VOL = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources"
from sources import read_abs_release  # noqa: E402

CY = read_abs_release(VOL)["census_year"]   # Census year of the home and car counts (labels only)
if not DATA_DIR:
    # Default: the repo's data/ folder next to src/ (bundle deploys keep this layout).
    _nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    DATA_DIR = "/Workspace" + os.path.dirname(os.path.dirname(os.path.dirname(_nb))) + "/data"
NOW = datetime.datetime.now(datetime.timezone.utc)
CHECKED = "2026-10-16"   # PRICES CHECKED: date the assumptions and tariffs below were checked against their sources.
                         # Car prices are NOT typed in here: see data/vehicle_models.csv and 05_crawl_vehicle_offers.


def save(df, schema, table, comment):
    full = f"`{CATALOG}`.{schema}.{table}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full)
    spark.sql(f"COMMENT ON TABLE {full} IS '{comment}'")
    print(full, spark.table(full).count())

# COMMAND ----------
# MAGIC %md ## 1. AIP weekly Adelaide pump prices
# MAGIC Each AIP city page embeds its 52-week series as `chartSeries` (week ending Sunday, cents per litre).
# MAGIC We merge into history so the table keeps growing beyond AIP's rolling 52 weeks.

# COMMAND ----------
from sources import AIP, fuel

if SOURCE_MODE == "download":
    fuel(VOL)   # AIP pages + DCCEEW petroleum statistics into the volume (sources.py)
for name in [f"aip_adelaide_{f.lower()}_latest.html" for f in AIP] + ["aps_latest.xlsx", "aps_latest.json"]:
    if not os.path.exists(f"{VOL}/{name}"):
        raise RuntimeError(f"{VOL}/{name} not found. Run scripts/fetch_sources.py and upload the folder (see README).")

rows = []
for fuel_name, url in AIP.items():
    html = open(f"{VOL}/aip_adelaide_{fuel_name.lower()}_latest.html", encoding="utf-8", errors="ignore").read()
    match = re.search(r"chartSeries\s*=\s*(\[.*?\]);\s*\n", html, re.S)
    if not match:
        raise RuntimeError(f"AIP page layout changed, no chartSeries found: {url}")
    series = json.loads(match.group(1))
    adelaide = next(s for s in series if s.get("name") == "Adelaide")
    for epoch_ms, cpl in adelaide["data"]:
        week = datetime.datetime.fromtimestamp(epoch_ms / 1000, datetime.timezone.utc).date()
        rows.append((week, fuel_name, float(cpl), url))

new = (spark.createDataFrame(rows, "week_ending date, fuel string, cents_per_litre double, source_url string")
       .withColumn("_source", F.concat(F.lit("Australian Institute of Petroleum (MotorMouth data); "), F.col("source_url")))
       .withColumn("_ingested_at", F.lit(NOW)))
target = f"`{CATALOG}`.`{BRONZE}`.aip_adelaide_weekly_prices"
if spark.catalog.tableExists(target):
    new.createOrReplaceTempView("aip_new")
    spark.sql(f"""MERGE INTO {target} t USING aip_new s
                  ON t.week_ending = s.week_ending AND t.fuel = s.fuel
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
else:
    new.write.saveAsTable(target)
spark.sql(f"COMMENT ON TABLE {target} IS 'Weekly average retail pump prices for Adelaide (week ending Sunday, cents per litre incl. GST and excise). Source: Australian Institute of Petroleum, MotorMouth data.'")
print("AIP weeks:", spark.table(target).groupBy("fuel").count().collect())

# COMMAND ----------
# MAGIC %md ## 2. Australian Petroleum Statistics (latest monthly extract)

# COMMAND ----------
aps_meta = json.load(open(f"{VOL}/aps_latest.json"))
aps_url, aps_name = aps_meta["url"], aps_meta["name"]
aps_bytes = open(f"{VOL}/aps_latest.xlsx", "rb").read()
print("APS extract:", aps_name, aps_url)

sales = pd.read_excel(io.BytesIO(aps_bytes), sheet_name="Sales by state and territory", engine="openpyxl")
sales = sales.rename(columns={"State": "state", "Month": "month",
                              "Automotive gasoline: total (ML)": "petrol_ml", "Diesel oil: total": "diesel_ml",
                              "Diesel oil: of which sales to retailers (ML)": "diesel_retail_ml"})
sales = sales[["state", "month", "petrol_ml", "diesel_ml", "diesel_retail_ml"]].dropna(subset=["state", "month"])
sales["month"] = pd.to_datetime(sales["month"]).dt.date
save(spark.createDataFrame(sales).withColumn("_source", F.lit(f"DCCEEW Australian Petroleum Statistics; {aps_name}; {aps_url}"))
     .withColumn("_ingested_at", F.lit(NOW)),
     BRONZE, "aps_sales_by_state", "Monthly petroleum product sales by state, megalitres. Source: DCCEEW Australian Petroleum Statistics.")

iea = pd.read_excel(io.BytesIO(aps_bytes), sheet_name="IEA days net import cover", engine="openpyxl").iloc[:, :3]
iea.columns = ["month", "net_imports_kt_per_day", "iea_days_net_import_cover"]
cover = pd.read_excel(io.BytesIO(aps_bytes), sheet_name="Consumption cover", engine="openpyxl")
cover = cover.rename(columns={"Month": "month", "Automotive gasoline (days)": "petrol_days_cover", "Diesel oil (days)": "diesel_days_cover"})
security = iea.merge(cover[["month", "petrol_days_cover", "diesel_days_cover"]], on="month", how="left")
security["month"] = pd.to_datetime(security["month"]).dt.date
save(spark.createDataFrame(security.dropna(subset=["month"])).withColumn("_source", F.lit(f"DCCEEW Australian Petroleum Statistics; {aps_name}; {aps_url}"))
     .withColumn("_ingested_at", F.lit(NOW)),
     BRONZE, "aps_import_cover", "Australia-wide fuel stock cover: IEA days of net import cover (obligation 90 days) and days of consumption cover for petrol and diesel. Source: DCCEEW Australian Petroleum Statistics.")

# COMMAND ----------
# MAGIC %md ## 3. Curated reference data (each value carries its source and the date it was checked)

# COMMAND ----------
assumptions = [
    ("km_per_car_per_year", 11100, "km", "Average distance per passenger vehicle per year, Australia (12 months to 30 Jun 2020; survey since ceased)",
     "ABS Survey of Motor Vehicle Use 2020", "https://www.abs.gov.au/statistics/industry/tourism-and-transport/survey-motor-vehicle-use-australia/latest-release"),
    ("fleet_petrol_l_per_100km", 11.1, "L/100km", "Average fuel use of the existing passenger fleet, Australia (2020)",
     "ABS Survey of Motor Vehicle Use 2020", "https://www.abs.gov.au/statistics/industry/tourism-and-transport/survey-motor-vehicle-use-australia/latest-release"),
    ("ev_kwh_per_100km_fleet", 16.0, "kWh/100km", "Typical small-EV energy use for the existing EV fleet (official lab figures for current small EVs are 15.5-16.5 kWh/100km, measured at the wall so charging losses are included)",
     "Green Vehicle Guide / NSW VESR", "https://greenvehicleguide.gov.au/"),
    ("petrol_kg_co2e_per_l", 2.3126, "kg CO2-e/L", "Petrol, cars, scope 1 combined gases: 34.2 GJ/kL x 67.62 kg/GJ",
     "National Greenhouse Accounts Factors 2025, Table 9", "https://www.dcceew.gov.au/sites/default/files/documents/national-greenhouse-account-factors-2025.pdf"),
    ("diesel_kg_co2e_per_l", 2.7178, "kg CO2-e/L", "Diesel, cars and light commercial, scope 1 combined gases: 38.6 GJ/kL x 70.41 kg/GJ",
     "National Greenhouse Accounts Factors 2025, Table 9", "https://www.dcceew.gov.au/sites/default/files/documents/national-greenhouse-account-factors-2025.pdf"),
    ("sa_grid_kg_co2e_per_kwh", 0.22, "kg CO2-e/kWh", "South Australian grid electricity, location-based scope 2",
     "National Greenhouse Accounts Factors 2025, Table 1", "https://www.dcceew.gov.au/sites/default/files/documents/national-greenhouse-account-factors-2025.pdf"),
    ("sa_stamp_duty_base", 60, "AUD", "SA motor vehicle stamp duty, non-commercial, dutiable value above $3,000: $60 + $4 per $100 or part above $3,000, on manufacturer list price",
     "RevenueSA", "https://www.revenuesa.sa.gov.au/stamp-duty-vehicles/rates"),
    ("sa_new_car_rego_package_metro", 749.52, "AUD", "First 12 months, metro, private: registration + Lifetime Support and Emergency Services levies $406.79 + lowest CTP $274.73 + admin $33 + plates $35 (from 1 Jul 2026)",
     "SA Government Gazette 2026/026; CTP Regulator dealer table 1 Sep 2026", "https://ctp.sa.gov.au/documents/Lowest-premium-for-dealers-non-ITCE-ITCE-report-effective-1-September-2026.pdf"),
]
save(spark.createDataFrame([(k, float(v), u, d, s, url, CHECKED) for k, v, u, d, s, url in assumptions],
                           "key string, value double, unit string, description string, source string, source_url string, checked_date string"),
     BRONZE, "ref_assumptions", "Curated assumptions with their public sources. Each is a stated assumption, not live data.")

tariffs = [
    # scenario, c/kWh incl GST, who can use it, source
    ("home_solar_soak", "Home charging 10am-4pm (solar soak, time-of-use)", 17.0431, "Home owners/renters with off-street parking and a time-of-use plan",
     "AER Default Market Offer 2026-27, SA Power Networks, residential time-of-use", "https://www.aer.gov.au/industry/retail/default-market-offer"),
    ("home_offpeak_night", "Home charging midnight-6am (off-peak, time-of-use)", 32.5506, "Homes with off-street parking and a time-of-use plan",
     "AER Default Market Offer 2026-27, SA Power Networks, residential time-of-use", "https://www.aer.gov.au/industry/retail/default-market-offer"),
    ("home_flat_rate", "Home charging on a flat-rate plan", 41.9103, "Homes with off-street parking",
     "AER Default Market Offer 2026-27, SA Power Networks, residential single rate", "https://www.aer.gov.au/industry/retail/default-market-offer"),
    ("solar_sharer_free", "Home charging noon-3pm on a Solar Sharer offer (free usage window)", 0.0, "Homes with off-street parking on an opt-in Solar Sharer offer (conditions apply)",
     "AER Default Market Offer 2026-27 determination (Solar Sharer Offer)", "https://www.legislation.gov.au/F2026L00643/asmade/2026-05-29/text"),
    ("public_dc_offpeak", "Public fast charger, RAA metro, outside 5-10pm", 66.0, "Anyone, including renters and apartment dwellers without off-street parking",
     "RAA Charge pricing (non-member)", "https://www.raa.com.au/help-centre/motoring-services-support/ev-charging-network"),
    ("public_dc_peak", "Public fast charger, RAA metro, 5-10pm", 75.0, "Anyone",
     "RAA Charge pricing (non-member)", "https://www.raa.com.au/help-centre/motoring-services-support/ev-charging-network"),
]
save(spark.createDataFrame([t + (CHECKED,) for t in tariffs],
                           "scenario string, description string, cents_per_kwh double, who_can_use string, source string, source_url string, checked_date string"),
     BRONZE, "ref_charging_tariffs", "Charging prices in SA (cents per kWh incl. GST, usage only, supply charge excluded). Home rates are AER DMO caps for 2026-27; public rates are RAA Charge.")

# Cars compared: data/vehicle_models.csv (manufacturer list price = the fallback that never expires, plus energy use).
# Current advertised prices come from the weekly crawl (05_crawl_vehicle_offers -> bronze.vehicle_offers_history).
models = pd.read_csv(f"{DATA_DIR}/vehicle_models.csv", dtype=str, keep_default_na=False)
for col in ("list_price", "energy_use"):
    models[col] = pd.to_numeric(models[col].replace("", None), errors="coerce")
models["efficiency_verified_official"] = models["efficiency_verified_official"].str.lower().eq("true")
models = models.replace({"": None}).astype(object).where(models.notna(), None)
save(spark.createDataFrame(models.to_dict("records"),
                           "make string, model string, variant string, fuel string, segment string, model_match string, variant_match string, "
                           "list_price double, list_price_source string, list_price_source_url string, list_price_checked string, "
                           "energy_use double, energy_unit string, efficiency_basis string, efficiency_source_url string, efficiency_verified_official boolean"),
     BRONZE, "dim_vehicle_models", "Cars in the cost comparison (seed: data/vehicle_models.csv): manufacturer list price before on-road costs with its source, and official or manufacturer energy use. model_match / variant_match are regexes used to match crawled offers.")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS `{CATALOG}`.`{BRONZE}`.vehicle_offers_history (
  crawl_id STRING, crawl_ts TIMESTAMP, brand STRING, page_type STRING, source_url STRING, page_url STRING,
  fetch_status STRING, http_status INT, page_chars INT, prices_in_text INT,
  make STRING, model STRING, variant STRING, fuel STRING, price DOUBLE, price_text STRING, price_type STRING,
  expiry DATE, terms STRING, accepted BOOLEAN, reason STRING, llm_endpoint STRING)
COMMENT 'Every weekly car-price check (05_crawl_vehicle_offers).'""")

# COMMAND ----------
# MAGIC %md ## 4. GOLD tables

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.fuel_price_adelaide_weekly
COMMENT 'Adelaide weekly average pump prices (cents per litre) with change against roughly a year earlier (closest available week 51-53 weeks back; AIP publishes a rolling 52 weeks, so history starts at the first week we captured). Source: AIP / MotorMouth.'
AS WITH p AS (
  SELECT week_ending,
         MAX(CASE WHEN fuel = 'ULP' THEN cents_per_litre END) AS ulp_cpl,
         MAX(CASE WHEN fuel = 'Diesel' THEN cents_per_litre END) AS diesel_cpl
  FROM `{CATALOG}`.`{BRONZE}`.aip_adelaide_weekly_prices GROUP BY week_ending),
y AS (
  SELECT p.week_ending, b.week_ending AS compared_with_week, b.ulp_cpl AS ulp_then, b.diesel_cpl AS diesel_then,
         ROW_NUMBER() OVER (PARTITION BY p.week_ending ORDER BY b.week_ending) AS rn
  FROM p JOIN p b ON b.week_ending BETWEEN date_sub(p.week_ending, 371) AND date_sub(p.week_ending, 357))
SELECT p.*, y.compared_with_week,
       ROUND(100 * (p.ulp_cpl / y.ulp_then - 1), 1) AS ulp_change_vs_year_ago_pct,
       ROUND(100 * (p.diesel_cpl / y.diesel_then - 1), 1) AS diesel_change_vs_year_ago_pct
FROM p LEFT JOIN y ON y.week_ending = p.week_ending AND y.rn = 1
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.sa_fuel_security_monthly
COMMENT 'South Australian petrol and diesel sales (ML per month) alongside Australia-wide fuel stock cover (IEA obligation is 90 days of net imports). Source: DCCEEW Australian Petroleum Statistics.'
AS SELECT s.month, s.petrol_ml AS sa_petrol_ml, s.diesel_ml AS sa_diesel_ml,
          c.iea_days_net_import_cover AS aus_iea_days_import_cover,
          c.petrol_days_cover AS aus_petrol_days_cover, c.diesel_days_cover AS aus_diesel_days_cover
FROM `{CATALOG}`.`{BRONZE}`.aps_sales_by_state s
LEFT JOIN `{CATALOG}`.`{BRONZE}`.aps_import_cover c USING (month)
WHERE s.state = 'SA'
""")

# Assumptions as variables for SQL
A = {r.key: r.value for r in spark.table(f"`{CATALOG}`.`{BRONZE}`.ref_assumptions").collect()}
latest = spark.sql(f"SELECT * FROM `{CATALOG}`.`{GOLD_SCHEMA}`.fuel_price_adelaide_weekly ORDER BY week_ending DESC LIMIT 1").first()
ULP, DIESEL, WEEK = latest.ulp_cpl / 100, latest.diesel_cpl / 100, latest.week_ending
KM, FLEET_L, EV_KWH = A["km_per_car_per_year"], A["fleet_petrol_l_per_100km"], A["ev_kwh_per_100km_fleet"]
PETROL_CO2, DIESEL_CO2, GRID_CO2 = A["petrol_kg_co2e_per_l"], A["diesel_kg_co2e_per_l"], A["sa_grid_kg_co2e_per_kwh"]
print(f"Prices week ending {WEEK}: ULP ${ULP:.3f}/L, diesel ${DIESEL:.3f}/L")

# Per-suburb fuel exposure: real car counts by fuel type (BITRE Jan 2026) x stated average km and fuel use.
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_fuel_exposure
COMMENT 'Per Adelaide POA: passenger cars by fuel (BITRE, 31 Jan 2026) and ESTIMATED annual fuel use and spend per household at the latest Adelaide pump prices (AIP week ending {WEEK}). Assumes every car drives the Australian average {KM:.0f} km/yr at {FLEET_L} L/100km (ABS SMVU 2020), so differences between suburbs come from car ownership and income, not distance driven. Hybrids are excluded. EV savings net of SA grid emissions.'
AS WITH cars AS (
  SELECT poa_code,
         SUM(CASE WHEN motive_power = 'Petrol' THEN no_vehicles END) AS petrol_cars,
         SUM(CASE WHEN motive_power = 'Diesel' THEN no_vehicles END) AS diesel_cars,
         SUM(CASE WHEN motive_power = 'HEV' THEN no_vehicles END) AS hybrid_cars,
         SUM(CASE WHEN motive_power = 'BEV/FCEV' THEN no_vehicles END) AS electric_cars
  FROM `{CATALOG}`.`{BRONZE}`.bitre_vehicles_poa
  WHERE state_abb = 'SA' AND vehicle_type = 'Passenger vehicles'
  GROUP BY poa_code),
-- Fleet skew: BITRE counts cars at the registered owner's postcode, so dealer, rental and business fleets land in a few POAs.
-- Flag a POA when its EV rate is far above what income predicts (residual z > 2.5) AND more cars are registered there than
-- households reported owning in the Census (ratio > 1.1). The second test keeps small, genuinely high-EV hills POAs.
fit AS (SELECT regr_slope(ev_per_1000_households, median_income) AS s, regr_intercept(ev_per_1000_households, median_income) AS i
        FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_energy_equity),
resid AS (SELECT g.poa_code, g.ev_per_1000_households - (fit.i + fit.s * g.median_income) AS r
          FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_energy_equity g CROSS JOIN fit),
skew AS (SELECT poa_code, r / STDDEV(r) OVER () AS ev_residual_z FROM resid)
SELECT g.poa_code, g.suburb_label, g.occupied_dwellings, g.median_income, g.seifa_score,
       c.petrol_cars, c.diesel_cars, c.hybrid_cars, c.electric_cars,
       ROUND((c.petrol_cars + c.diesel_cars) / g.occupied_dwellings, 2)                         AS fuel_cars_per_home,
       ROUND((c.petrol_cars + c.diesel_cars) * {KM} * {FLEET_L} / 100 / g.occupied_dwellings, 0) AS est_litres_per_home_per_year,
       ROUND((c.petrol_cars * {ULP} + c.diesel_cars * {DIESEL}) * {KM} * {FLEET_L} / 100 / g.occupied_dwellings, 0) AS est_fuel_spend_per_home_per_year,
       ROUND(100 * (c.petrol_cars * {ULP} + c.diesel_cars * {DIESEL}) * {KM} * {FLEET_L} / 100 / g.occupied_dwellings
             / NULLIF(g.median_income * 52, 0), 1)                                              AS est_fuel_spend_pct_of_median_income,
       ROUND(c.electric_cars * {KM} * {FLEET_L} / 100, 0)                                       AS est_litres_avoided_by_evs_per_year,
       ROUND(c.electric_cars * {KM} * ({FLEET_L} / 100 * {ULP} - {EV_KWH} / 100 * 0.419103), 0) AS est_fuel_bill_avoided_by_evs_flat_rate,
       ROUND(c.electric_cars * {KM} * ({FLEET_L} / 100 * {PETROL_CO2} - {EV_KWH} / 100 * {GRID_CO2}) / 1000, 1) AS est_tonnes_co2e_avoided_by_evs_per_year,
       sb.solar_estimate_unreliable,
       ROUND((c.petrol_cars + c.diesel_cars + c.hybrid_cars + c.electric_cars) / g.occupied_dwellings
             / NULLIF(cp.cars_per_dwelling, 0), 2)                                              AS registered_to_census_car_ratio,
       ROUND(k.ev_residual_z, 2)                                                                AS ev_residual_z,
       COALESCE(k.ev_residual_z > 2.5
                AND (c.petrol_cars + c.diesel_cars + c.hybrid_cars + c.electric_cars) / g.occupied_dwellings
                    / NULLIF(cp.cars_per_dwelling, 0) > 1.1, FALSE)                             AS fleet_skew,
       COALESCE(sb.solar_estimate_unreliable, FALSE)
         OR COALESCE((c.petrol_cars + c.diesel_cars + c.hybrid_cars + c.electric_cars) / g.occupied_dwellings
                     / NULLIF(cp.cars_per_dwelling, 0) >= 1.5, FALSE)
         OR COALESCE(k.ev_residual_z > 2.5
                     AND (c.petrol_cars + c.diesel_cars + c.hybrid_cars + c.electric_cars) / g.occupied_dwellings
                         / NULLIF(cp.cars_per_dwelling, 0) > 1.1, FALSE)                        AS fuel_estimate_unreliable
FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_energy_equity g
JOIN cars c USING (poa_code)
LEFT JOIN `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_solar_battery sb USING (poa_code)
LEFT JOIN `{CATALOG}`.`{SILVER}`.census_poa cp USING (poa_code)
LEFT JOIN skew k USING (poa_code)
""")
fuel_comments = {
    "registered_to_census_car_ratio": f"BITRE registered passenger cars per home (latest release) / cars per home reported in the {CY} Census. About 1.0 is normal; well above 1 means business or fleet registrations, or homes built after {CY}.",
    "ev_residual_z": "Standardised residual of EVs per 1,000 homes against a linear fit on median income across all POAs.",
    "fleet_skew": "TRUE when EV uptake is far above what income predicts (ev_residual_z > 2.5) AND registered cars exceed Census household cars (ratio > 1.1): dealer, rental or business fleets registered here (e.g. postcodes 5000, 5031). Exclude from household EV rankings.",
    "fuel_estimate_unreliable": "TRUE for growth estates (solar_estimate_unreliable), fleet_skew POAs, or POAs with at least 1.5x more registered cars than Census household cars. Exclude from fuel-spend rankings.",
}
for col, text in fuel_comments.items():
    spark.sql(f"ALTER TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_fuel_exposure ALTER COLUMN {col} COMMENT '{text}'")

# State-wide: what SA's EV fleet already displaces, against actual SA petrol sales.
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.sa_ev_fuel_displacement
COMMENT 'ESTIMATE of the petrol and CO2 that South Australia''s battery/fuel-cell electric passenger cars (BITRE, 31 Jan 2026) avoid each year, compared with SA petrol sales over the latest 12 months (DCCEEW APS). Assumes {KM:.0f} km/yr, {FLEET_L} L/100km replaced, {EV_KWH} kWh/100km on the SA grid.'
AS WITH ev AS (SELECT SUM(no_vehicles) n FROM `{CATALOG}`.`{BRONZE}`.bitre_vehicles_poa
               WHERE state_abb = 'SA' AND vehicle_type = 'Passenger vehicles' AND motive_power = 'BEV/FCEV'),
     ice AS (SELECT SUM(no_vehicles) n FROM `{CATALOG}`.`{BRONZE}`.bitre_vehicles_poa
             WHERE state_abb = 'SA' AND vehicle_type = 'Passenger vehicles' AND motive_power IN ('Petrol', 'Diesel')),
     sales AS (SELECT SUM(sa_petrol_ml) petrol_ml_12m, SUM(sa_diesel_ml) diesel_ml_12m, MAX(month) latest_month
               FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_fuel_security_monthly
               WHERE month > add_months((SELECT MAX(month) FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_fuel_security_monthly), -12)),
     cover AS (SELECT aus_iea_days_import_cover, aus_petrol_days_cover, aus_diesel_days_cover
               FROM `{CATALOG}`.`{GOLD_SCHEMA}`.sa_fuel_security_monthly ORDER BY month DESC LIMIT 1)
SELECT ev.n AS sa_electric_passenger_cars, ice.n AS sa_petrol_diesel_passenger_cars,
       ROUND(100 * ev.n / (ev.n + ice.n), 2) AS ev_share_of_fuel_and_ev_cars_pct,
       ROUND(ev.n * {KM} * {FLEET_L} / 100 / 1e6, 1) AS est_ml_petrol_avoided_per_year,
       sales.petrol_ml_12m AS sa_petrol_sales_ml_last_12m, sales.diesel_ml_12m AS sa_diesel_sales_ml_last_12m, sales.latest_month,
       ROUND(100 * (ev.n * {KM} * {FLEET_L} / 100 / 1e6) / sales.petrol_ml_12m, 2) AS est_avoided_as_pct_of_sa_petrol_sales,
       ROUND(ev.n * {KM} * {FLEET_L} / 100 * {ULP} / 1e6, 1) AS est_petrol_spend_avoided_m_aud_per_year,
       ROUND(ev.n * {KM} * ({FLEET_L} / 100 * {PETROL_CO2} - {EV_KWH} / 100 * {GRID_CO2}) / 1000, 0) AS est_tonnes_co2e_avoided_per_year,
       cover.aus_iea_days_import_cover, cover.aus_petrol_days_cover, cover.aus_diesel_days_cover,
       DATE'{WEEK}' AS fuel_price_week_ending, {ULP} AS ulp_per_litre
FROM ev, ice, sales, cover
""")

# COMMAND ----------
# MAGIC %md ## 5. GOLD - cost of switching: car x where you can charge
# MAGIC Five-year cost = price + 5 years of energy at {KM} km/yr. Excludes insurance, servicing, tyres and resale value.
# MAGIC
# MAGIC **Which price?** For each car in `dim_vehicle_models`: the cheapest *current* drive-away offer from the latest weekly crawl
# MAGIC (accepted = price found verbatim on the page; current = expiry on or after today, or no expiry stated and crawled in the
# MAGIC last 14 days). Otherwise the fallback that never expires: manufacturer list price + SA stamp duty + first-year rego/CTP
# MAGIC (dealer delivery is extra). `price_basis` says which one was used.

# COMMAND ----------
DUTY_BASE, REGO_PKG = A["sa_stamp_duty_base"], A["sa_new_car_rego_package_metro"]
spark.udf.register("sa_stamp_duty", lambda v: None if v is None else
                   (60.0 + 4.0 * math.ceil((v - 3000) / 100.0) if v > 3000 else None), "double")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.vehicle_offers_current
COMMENT 'Current advertised new-car prices from the weekly crawl: accepted rows (price found verbatim on the page) from the latest crawl of each page, not expired (no stated expiry = valid for 14 days after the crawl). Covers every car on the crawled pages, not only the ones in the cost comparison.'
AS WITH latest AS (
  SELECT * FROM `{CATALOG}`.`{BRONZE}`.vehicle_offers_history
  QUALIFY crawl_id = MAX(crawl_id) OVER (PARTITION BY page_url))
SELECT brand, make, model, variant, fuel, price, price_type, expiry, terms, page_type, page_url, source_url,
       to_date(crawl_ts) AS checked_date
FROM latest
WHERE accepted AND (expiry >= current_date() OR (expiry IS NULL AND to_date(crawl_ts) >= current_date() - INTERVAL 14 DAYS))
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.vehicle_cost_comparison
COMMENT 'Cheapest new cars in SA compared on price and running cost. Electric cars are costed for every charging option (home solar soak, overnight, flat rate, free Solar Sharer window, public fast charger) at {KM:.0f} km/yr; petrol cars at the latest Adelaide ULP price (AIP week ending {WEEK}). Five-year cost = price + 5 years of energy only. price_basis says whether price_on_road is a current advertised offer or the list price + SA on-road fallback.'
AS WITH m AS (SELECT * FROM `{CATALOG}`.`{BRONZE}`.dim_vehicle_models),
offer AS (
  SELECT m.make, m.model, m.variant, o.price, o.expiry, o.terms, o.page_url, o.page_type, o.checked_date
  FROM m JOIN `{CATALOG}`.`{GOLD_SCHEMA}`.vehicle_offers_current o
    ON lower(o.make) = lower(m.make) AND lower(o.fuel) = lower(m.fuel) AND o.price_type = 'drive_away'
   -- some models write the model without the make ("3" for MG3), so match "<make> <model>" too
   AND (lower(o.model) RLIKE m.model_match OR lower(concat(o.make, ' ', o.model)) RLIKE m.model_match)
   AND lower(coalesce(o.variant, '')) RLIKE m.variant_match
  QUALIFY ROW_NUMBER() OVER (PARTITION BY m.make, m.model, m.variant ORDER BY o.checked_date DESC, o.price) = 1),
v AS (
  SELECT m.make, m.model, m.variant, m.fuel, m.energy_use, m.energy_unit, m.efficiency_basis, m.efficiency_verified_official,
         m.list_price,
         CASE WHEN o.price IS NOT NULL THEN 'drive_away' ELSE 'list' END AS price_type,
         o.price AS drive_away_price,
         sa_stamp_duty(m.list_price) AS stamp_duty_on_list_price,
         CASE WHEN o.price IS NULL THEN {REGO_PKG} END AS first_year_rego_ctp_admin_plates,
         COALESCE(o.price, m.list_price + sa_stamp_duty(m.list_price) + {REGO_PKG}) AS price_on_road,
         CASE WHEN o.price IS NOT NULL THEN concat(CASE o.page_type WHEN 'dealer_offers' THEN 'dealer offer'
                                                                    WHEN 'manufacturer_offers' THEN 'manufacturer offer'
                                                                    ELSE 'advertised price' END, ', checked ', string(o.checked_date))
              WHEN m.list_price IS NOT NULL THEN 'list price + SA on-road (offer expired or unreadable)'
              ELSE 'no current price' END AS price_basis,
         COALESCE(o.checked_date, to_date(m.list_price_checked)) AS price_checked_date,
         o.terms AS offer_terms, o.expiry AS offer_expiry,
         COALESCE(o.page_url, m.list_price_source_url) AS price_source_url
  FROM m LEFT JOIN offer o ON o.make = m.make AND o.model = m.model AND o.variant <=> m.variant),
scen AS (
  SELECT v.*, t.scenario, t.description AS charging_option, t.who_can_use, t.cents_per_kwh,
         ROUND(energy_use / 100 * t.cents_per_kwh / 100, 4) AS energy_cost_per_km
  FROM v JOIN `{CATALOG}`.`{BRONZE}`.ref_charging_tariffs t ON v.fuel = 'Electric' AND v.energy_use IS NOT NULL
  UNION ALL
  SELECT v.*, NULL, 'Not costed: no verified energy-use figure', NULL, NULL, NULL
  FROM v WHERE v.energy_use IS NULL
  UNION ALL
  SELECT v.*, 'petrol' AS scenario, 'Petrol at the pump (Adelaide average)' AS charging_option, 'Anyone' AS who_can_use, NULL AS cents_per_kwh,
         ROUND(energy_use / 100 * {ULP}, 4) AS energy_cost_per_km
  FROM v WHERE v.fuel = 'Petrol')
SELECT make, model, variant, fuel, price_type, drive_away_price, list_price,
       stamp_duty_on_list_price, first_year_rego_ctp_admin_plates,
       price_type = 'list' AS price_excludes_dealer_delivery,
       price_on_road, price_basis, price_checked_date, offer_terms, offer_expiry, price_source_url,
       price_source_url AS source_url,
       energy_use, energy_unit, efficiency_basis, efficiency_verified_official,
       scenario, charging_option, who_can_use, cents_per_kwh,
       energy_cost_per_km,
       ROUND(energy_cost_per_km * {KM}, 0) AS energy_cost_per_year,
       ROUND(CASE WHEN fuel = 'Electric' THEN energy_use / 100 * {KM} * {GRID_CO2}
                  ELSE energy_use / 100 * {KM} * {PETROL_CO2} END / 1000, 2) AS tonnes_co2e_per_year,
       ROUND(price_on_road + 5 * energy_cost_per_km * {KM}, 0) AS five_year_cost_price_plus_energy,
       DATE'{WEEK}' AS fuel_price_week_ending, string(price_checked_date) AS prices_checked
FROM scen
""")

# COMMAND ----------
# MAGIC %md ## Checks

# COMMAND ----------
display(spark.table(f"`{CATALOG}`.`{GOLD_SCHEMA}`.sa_ev_fuel_displacement"))
display(spark.sql(f"""SELECT make, model, fuel, price_on_road, price_basis, charging_option, energy_cost_per_km, energy_cost_per_year,
                             tonnes_co2e_per_year, five_year_cost_price_plus_energy
                      FROM `{CATALOG}`.`{GOLD_SCHEMA}`.vehicle_cost_comparison ORDER BY model, energy_cost_per_year"""))
display(spark.sql(f"""SELECT poa_code, suburb_label, fuel_cars_per_home, est_fuel_spend_per_home_per_year, est_fuel_spend_pct_of_median_income
                      FROM `{CATALOG}`.`{GOLD_SCHEMA}`.suburb_fuel_exposure WHERE poa_code IN ('5112','5066','5113','5108') ORDER BY poa_code"""))

# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - story v2: one governed suburb profile, barriers and charger reach
# MAGIC "The sun doesn't discriminate. The plug does." This notebook builds the tables the Genie agent and the app both read,
# MAGIC so an answer in Genie and a number on the map always agree.
# MAGIC
# MAGIC | Table | Grain | What it adds |
# MAGIC |---|---|---|
# MAGIC | `gold.fast_charger_buffers_5km` | charger | 5 km buffer per fast charger (ST_Buffer in EPSG:7855, metres) |
# MAGIC | `gold.fast_charger_coverage` | POA | share of each postcode's area within 5 km of a fast charger |
# MAGIC | `gold.suburb_barrier_diagnosis` | POA | which barrier holds EV uptake back: charger access, home charging, upfront cost |
# MAGIC | `gold.suburb_profile` | POA | every measure, flag, the SEIFA quintile and ATO income in one row: the table Genie should use |
# MAGIC | `gold.suburb_metrics` | metric view | home-weighted measures (never an average of suburb rates) |
# MAGIC
# MAGIC Runs after `03_solar_battery`, `04_fuel_economics` and `07_income` (it reads their flags and the ATO income table). Real data only; no invented numbers.

# COMMAND ----------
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
G = f"`{CATALOG}`.`{GOLD_SCHEMA}`"


def comment_columns(table, comments):
    for col, text in comments.items():
        escaped = text.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {G}.{table} ALTER COLUMN {col} COMMENT '{escaped}'")


OCM_NOTE = "Open Charge Map community data; real network may be larger; distances are an upper bound and coverage a lower bound."
spark.sql(f"COMMENT ON TABLE {G}.fast_charger_locations IS 'Fast chargers (at least 50 kW) in SA from Open Charge Map. {OCM_NOTE}'")

# COMMAND ----------
# MAGIC %md ## 0. Regions: ABS ASGS SA4 within Greater Adelaide (the edition matching the Census year, else 2021)
# MAGIC Each postcode is placed in the SA4 region that contains its centroid (spatial join on Unity Catalog GEOMETRY).
# MAGIC Display labels: North, West, South and "East & Hills" (ABS "Adelaide - Central and Hills"). Postcodes whose centroid
# MAGIC falls outside the four Greater Adelaide SA4s are labelled "Outside Greater Adelaide".

# COMMAND ----------
import json
import os
from datetime import datetime, timezone

from sources import read_abs_release, sa4

try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    SOURCE_MODE = "download"
RAW = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources"
# The ABS release 00_download_sources loaded: years for labels and the suburb_profile release columns.
ABS = read_abs_release(RAW)
CY, SY = ABS["census_year"], ABS["seifa_year"]
if SOURCE_MODE == "download":
    sa4(RAW)   # ABS SA4 regions -> geo/sa4_sa.geojson (sources.py)
elif not os.path.exists(f"{RAW}/geo/sa4_sa.geojson"):
    raise RuntimeError(f"{RAW}/geo/sa4_sa.geojson not found. Run scripts/fetch_sources.py and upload the folder (see README).")
sa4_payload = json.load(open(f"{RAW}/geo/sa4_sa.geojson"))
features = sa4_payload["features"]
SA4_YEAR = sa4_payload.get("asgs_year", 2021)
SA4_SOURCE = sa4_payload.get("source_url", "https://geo.abs.gov.au/arcgis/rest/services/ASGS2021/SA4/MapServer")
if len(features) < 4:
    raise RuntimeError(f"ABS SA4 service returned {len(features)} regions; expected at least 4")
downloaded_at = datetime.fromtimestamp(os.path.getmtime(f"{RAW}/geo/sa4_sa.geojson"), timezone.utc).isoformat(timespec="seconds")
sa4_rows = [(str(f["properties"].get("sa4_code") or f["properties"]["sa4_code_2021"]),
             f["properties"].get("sa4_name") or f["properties"]["sa4_name_2021"], json.dumps(f["geometry"]), SA4_SOURCE, downloaded_at)
            for f in features]
(spark.createDataFrame(sa4_rows, "sa4_code string, sa4_name string, geometry_geojson string, source_url string, downloaded_at string")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"`{CATALOG}`.`{BRONZE}`.abs_sa4_sa"))
spark.sql(f"COMMENT ON TABLE `{CATALOG}`.`{BRONZE}`.abs_sa4_sa IS 'ABS ASGS {SA4_YEAR} Statistical Areas Level 4 for South Australia, from the ABS ASGS{SA4_YEAR} SA4 MapServer (geo.abs.gov.au), simplified to about 50 m.'")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.suburb_region
COMMENT 'Region of each Adelaide postcode: the ABS ASGS {SA4_YEAR} SA4 that contains the postcode centroid, with a short display label, plus distance from the Adelaide GPO and a distance band.'
AS WITH sa4 AS (SELECT sa4_code, sa4_name, st_geomfromgeojson(geometry_geojson) AS g FROM `{CATALOG}`.`{BRONZE}`.abs_sa4_sa),
e AS (SELECT poa_code, latitude, longitude, distance_to_cbd_km FROM {G}.suburb_energy_equity)
SELECT e.poa_code, sa4.sa4_code, sa4.sa4_name,
       -- By ABS SA4 name, so a new ASGS edition with different codes still maps to the same regions.
       CASE WHEN sa4.sa4_name = 'Adelaide - North' THEN 'North' WHEN sa4.sa4_name = 'Adelaide - West' THEN 'West'
            WHEN sa4.sa4_name = 'Adelaide - South' THEN 'South' WHEN sa4.sa4_name = 'Adelaide - Central and Hills' THEN 'East & Hills'
            ELSE 'Outside Greater Adelaide' END AS region,
       e.distance_to_cbd_km,
       CASE WHEN e.distance_to_cbd_km < 10 THEN '0-10 km' WHEN e.distance_to_cbd_km < 20 THEN '10-20 km' ELSE '20+ km' END AS distance_band
FROM e LEFT JOIN sa4 ON st_contains(sa4.g, st_point(e.longitude, e.latitude, 4326))
""")
comment_columns("suburb_region", {
    "sa4_code": f"ABS ASGS {SA4_YEAR} SA4 code containing the postcode centroid.",
    "sa4_name": f"ABS ASGS {SA4_YEAR} SA4 name.",
    "region": "Display region: North (ABS Adelaide - North), West (Adelaide - West), South (Adelaide - South), East & Hills (ABS Adelaide - Central and Hills, which includes the CBD and inner east). Centroid-based.",
    "distance_to_cbd_km": "Straight-line (haversine) distance from the postcode centroid to the Adelaide GPO (-34.9285, 138.6007), km.",
    "distance_band": "Distance band from the Adelaide GPO, centroid-based: 0-10 km, 10-20 km, 20+ km.",
})
display(spark.sql(f"SELECT region, distance_band, COUNT(*) postcodes FROM {G}.suburb_region GROUP BY ALL ORDER BY 1, 2"))

# COMMAND ----------
# MAGIC %md ## 1. Fast-charger reach (spatial SQL on Unity Catalog GEOMETRY)
# MAGIC Buffers are drawn in EPSG:7855 (GDA2020 / MGA zone 55, metres) so "5 km" really is 5 km, then transformed back to WGS84.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fast_charger_buffers_5km
COMMENT '5 km buffer around each fast charger (at least 50 kW), drawn in EPSG:7855 metres. {OCM_NOTE}'
AS SELECT ocm_id, title, max_power_kw, latitude, longitude,
          st_asgeojson(st_transform(st_buffer(st_transform(st_point(longitude, latitude, 4326), 7855), 5000), 4326)) AS buffer_geojson
FROM {G}.fast_charger_locations
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {G}.fast_charger_coverage
COMMENT 'Share of each Adelaide postcode''s area within 5 km of a fast charger (at least 50 kW). Computed with ST_Union_Agg, ST_Intersection and ST_Area in EPSG:7855. {OCM_NOTE}'
AS WITH reach AS (
  SELECT st_union_agg(st_buffer(st_transform(st_point(longitude, latitude, 4326), 7855), 5000)) AS g
  FROM {G}.fast_charger_locations),
poa AS (SELECT poa_code, occupied_dwellings, st_transform(boundary_geometry, 7855) AS g FROM {G}.suburb_energy_equity_map)
SELECT poa.poa_code,
       ROUND(st_area(poa.g) / 1e6, 2)                                                   AS poa_area_km2,
       ROUND(100 * st_area(st_intersection(poa.g, reach.g)) / st_area(poa.g), 1)        AS pct_area_within_5km_fast,
       ROUND(poa.occupied_dwellings * st_area(st_intersection(poa.g, reach.g)) / st_area(poa.g), 0) AS homes_within_5km_fast_est
FROM poa CROSS JOIN reach
""")
comment_columns("fast_charger_coverage", {
    "poa_code": f"ABS {CY} Postal Area code (postcode).",
    "poa_area_km2": "Postcode area in square kilometres (EPSG:7855).",
    "pct_area_within_5km_fast": "Percent of the postcode area within 5 km of a fast charger. Lower bound (Open Charge Map is incomplete).",
    "homes_within_5km_fast_est": "Estimated homes within 5 km of a fast charger, assuming homes are spread evenly across the postcode.",
})

# COMMAND ----------
# MAGIC %md ## 2. Barrier diagnosis
# MAGIC A postcode is "behind" when its EV rate is below the metro home-weighted rate (reliable postcodes only). Each barrier is a rule
# MAGIC on real Census and charger data; the primary barrier is the most severe of those that apply (min-max normalised).

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.suburb_barrier_diagnosis
COMMENT 'Per Adelaide postcode: is EV uptake behind the metro rate, which barriers apply (fast-charger access, home charging, upfront cost) and which is primary. Rules use the {CY} Census, Open Charge Map and the latest BITRE registrations. data_artefact = growth estate or fleet registrations, not a household rate.'
AS WITH base AS (
  SELECT e.poa_code, e.suburb_label, e.occupied_dwellings, e.ev_per_1000_households, e.ev_registrations,
         e.nearest_fast_charger_km, e.pct_renters, e.pct_apartments, e.median_income, e.pct_car_commute, e.distance_to_cbd_km,
         COALESCE(sb.solar_estimate_unreliable, FALSE) AS solar_estimate_unreliable, COALESCE(fx.fleet_skew, FALSE) AS fleet_skew
  FROM {G}.suburb_energy_equity e
  LEFT JOIN {G}.suburb_solar_battery sb USING (poa_code)
  LEFT JOIN {G}.suburb_fuel_exposure fx USING (poa_code)),
metro AS (SELECT 1000 * SUM(ev_registrations) / SUM(occupied_dwellings) AS ev_rate
          FROM base WHERE NOT solar_estimate_unreliable AND NOT fleet_skew),
-- Income quintiles weighted by homes: the bottom two hold the 40% of homes with the lowest median income.
income AS (SELECT poa_code, SUM(occupied_dwellings) OVER (ORDER BY median_income, poa_code) / SUM(occupied_dwellings) OVER () AS cum_home_share
           FROM base),
flags AS (
  SELECT b.*, ROUND(m.ev_rate - b.ev_per_1000_households, 1) AS ev_gap_per_1000,
         COALESCE(b.nearest_fast_charger_km > 5, TRUE)           AS barrier_charger_access,
         b.pct_renters >= 35 OR b.pct_apartments >= 20           AS barrier_home_charging,
         i.cum_home_share <= 0.4                                 AS barrier_upfront_cost,
         ROUND(b.pct_car_commute / 100 * b.distance_to_cbd_km, 1) AS drive_dependency,
         m.ev_rate AS metro_ev_per_1000
  FROM base b CROSS JOIN metro m JOIN income i USING (poa_code)),
sev AS (
  SELECT *,
    (COALESCE(nearest_fast_charger_km, MAX(nearest_fast_charger_km) OVER ()) - MIN(nearest_fast_charger_km) OVER ())
      / (MAX(nearest_fast_charger_km) OVER () - MIN(nearest_fast_charger_km) OVER ())                         AS sev_charger,
    ((pct_renters + pct_apartments) - MIN(pct_renters + pct_apartments) OVER ())
      / (MAX(pct_renters + pct_apartments) OVER () - MIN(pct_renters + pct_apartments) OVER ())               AS sev_home,
    (MAX(median_income) OVER () - median_income) / (MAX(median_income) OVER () - MIN(median_income) OVER ())  AS sev_cost
  FROM flags)
SELECT poa_code, suburb_label, occupied_dwellings, ev_per_1000_households, ROUND(metro_ev_per_1000, 1) AS metro_ev_per_1000,
       ev_gap_per_1000, nearest_fast_charger_km, pct_renters, pct_apartments, median_income,
       barrier_charger_access, barrier_home_charging, barrier_upfront_cost, drive_dependency,
       CASE WHEN solar_estimate_unreliable OR fleet_skew THEN 'data_artefact'
            WHEN ev_gap_per_1000 <= 0 THEN 'none'
            WHEN NOT (barrier_charger_access OR barrier_home_charging OR barrier_upfront_cost) THEN 'other'
            ELSE element_at(array_sort(filter(array(
                   named_struct('s', IF(barrier_charger_access, sev_charger, -1D), 'b', 'charger_access'),
                   named_struct('s', IF(barrier_home_charging, sev_home, -1D), 'b', 'home_charging'),
                   named_struct('s', IF(barrier_upfront_cost, sev_cost, -1D), 'b', 'upfront_cost')), x -> x.s >= 0),
                 (l, r) -> CASE WHEN l.s > r.s THEN -1 WHEN l.s < r.s THEN 1 ELSE 0 END), 1).b END AS primary_barrier,
       CAST(barrier_charger_access AS INT) + CAST(barrier_home_charging AS INT) + CAST(barrier_upfront_cost AS INT) AS barrier_count,
       IF(ev_gap_per_1000 > 0 AND NOT solar_estimate_unreliable AND NOT fleet_skew, occupied_dwellings, 0) AS households_behind
FROM sev
""")
comment_columns("suburb_barrier_diagnosis", {
    "metro_ev_per_1000": "Metro EVs per 1,000 homes, home-weighted, excluding growth estates and fleet-skewed postcodes.",
    "ev_gap_per_1000": "Metro EV rate minus this postcode's rate. Positive = behind the city.",
    "barrier_charger_access": "TRUE when the nearest fast charger (at least 50 kW) is more than 5 km away, or none is known. Upper-bound distance (Open Charge Map).",
    "barrier_home_charging": "TRUE when at least 35% of homes are rented or at least 20% are apartments: many households cannot install a home charger.",
    "barrier_upfront_cost": "TRUE when median household income is in the bottom two home-weighted income quintiles (the 40% of homes with the lowest income).",
    "drive_dependency": "Proxy for fuel exposure: share of commuters who drive x distance to the CBD (km). Not measured kilometres.",
    "primary_barrier": "data_artefact (growth estate or fleet registrations), none (not behind), charger_access, home_charging, upfront_cost (most severe of those that apply, min-max normalised), or other (behind, no rule applies).",
    "barrier_count": "Number of barriers that apply (0-3).",
    "households_behind": "Homes in postcodes behind the metro EV rate (0 if not behind or a data artefact).",
})

# COMMAND ----------
# MAGIC %md ## 3. `gold.suburb_profile` - the one table Genie and the app share

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.suburb_profile
COMMENT 'One row per Adelaide postcode (ABS {CY} POA) with every Green Divide measure: Census {CY} demographics, SEIFA {SY}, CER rooftop solar (2001 to latest month) and home batteries (since 1 Jul 2025), BITRE EVs (latest release), Open Charge Map fast chargers, estimated fuel spend (AIP prices, ABS SMVU 2020 km), ATO taxable income by postcode (latest income year, individuals who lodged), barrier diagnosis and data-quality flags. Use household_rates_reliable to exclude growth estates and fleet registrations from rankings and quintiles. seifa_quintile matches the app''s energy ladder. census_year, seifa_year and years_mismatch record the ABS releases used.'
AS WITH j AS (
  SELECT e.poa_code, e.suburb_label, e.occupied_dwellings, e.seifa_score, e.irsad_decile, e.median_income,
         e.pct_renters, e.pct_apartments, e.pct_car_commute, e.distance_to_cbd_km, e.nearest_fast_charger_km,
         sb.solar_systems_total, sb.pct_homes_with_solar_est, sb.homes_without_solar_est, sb.avg_solar_system_kw,
         sb.avg_new_solar_system_kw, sb.batteries, sb.batteries_per_1000_homes, sb.batteries_per_100_solar_homes, sb.avg_battery_kwh,
         e.ev_registrations, e.ev_per_1000_households,
         fx.petrol_cars, fx.diesel_cars, fx.hybrid_cars, fx.est_fuel_spend_per_home_per_year, fx.est_fuel_spend_pct_of_median_income,
         fx.est_litres_avoided_by_evs_per_year, fx.est_tonnes_co2e_avoided_by_evs_per_year,
         c.pct_area_within_5km_fast, c.homes_within_5km_fast_est,
         b.ev_gap_per_1000, b.barrier_charger_access, b.barrier_home_charging, b.barrier_upfront_cost, b.primary_barrier,
         b.barrier_count, b.households_behind, b.drive_dependency,
         COALESCE(sb.solar_estimate_unreliable, FALSE) AS solar_estimate_unreliable,
         COALESCE(fx.fleet_skew, FALSE) AS fleet_skew,
         COALESCE(fx.fuel_estimate_unreliable, FALSE) AS fuel_estimate_unreliable,
         fx.registered_to_census_car_ratio,
         r.region, r.sa4_name, r.distance_band,
         i.ato_income_year, i.ato_individuals, i.ato_median_taxable_income, i.ato_average_taxable_income, i.ato_median_salary_wages,
         i.ato_pct_with_salary_wages, i.ato_pct_with_net_rent, i.ato_pct_with_business_income, i.ato_median_total_deductions,
         i.ato_median_super_balance, i.ato_median_taxable_income_2013_14, i.ato_median_income_growth_pct_since_2013_14,
         COALESCE(i.ato_income_available, FALSE) AS ato_income_available
  FROM {G}.suburb_energy_equity e
  LEFT JOIN {G}.suburb_income i USING (poa_code)
  LEFT JOIN {G}.suburb_region r USING (poa_code)
  LEFT JOIN {G}.suburb_solar_battery sb USING (poa_code)
  LEFT JOIN {G}.suburb_fuel_exposure fx USING (poa_code)
  LEFT JOIN {G}.fast_charger_coverage c USING (poa_code)
  LEFT JOIN {G}.suburb_barrier_diagnosis b USING (poa_code))
SELECT j.*, NOT solar_estimate_unreliable AND NOT fleet_skew AS household_rates_reliable,
       CASE WHEN NOT solar_estimate_unreliable AND NOT fleet_skew
            THEN NTILE(5) OVER (PARTITION BY (NOT solar_estimate_unreliable AND NOT fleet_skew) ORDER BY seifa_score) END AS seifa_quintile,
       CASE WHEN NOT solar_estimate_unreliable AND NOT fleet_skew AND ato_income_available
            THEN NTILE(5) OVER (PARTITION BY (NOT solar_estimate_unreliable AND NOT fleet_skew AND ato_income_available)
                                ORDER BY ato_median_taxable_income, poa_code) END AS ato_income_quintile,
       RANK() OVER (ORDER BY ev_per_1000_households) AS ev_rank_lowest_first,
       COUNT(*) OVER () AS postcodes_total,
       {int(CY)} AS census_year, {int(SY)} AS seifa_year, {str(int(CY) != int(SY)).upper()} AS years_mismatch
FROM j
""")
comment_columns("suburb_profile", {
    "household_rates_reliable": f"FALSE for growth estates built after the {CY} Census and for fleet-skewed postcodes (dealer or business registrations). Exclude FALSE rows from rankings, quintiles and city-wide rates.",
    "seifa_quintile": "Adelaide-relative SEIFA IRSAD fifth among reliable postcodes: 1 = least advantaged, 5 = most. NULL when household_rates_reliable is FALSE. Same grouping as the app's energy ladder.",
    "ev_rank_lowest_first": "Rank of EVs per 1,000 homes among all postcodes, 1 = lowest. Use it to quote a rank instead of saying lowest or highest.",
    "postcodes_total": "Number of Adelaide postcodes in the profile (for rank of N statements).",
    "pct_homes_with_solar_est": f"Estimated % of homes with rooftop solar (CER systems since 2001 / {CY} Census homes, capped at 100). The solar-adoption measure. Upper bound.",
    "batteries_per_1000_homes": "Home batteries installed since 1 July 2025 (Cheaper Home Batteries Program) per 1,000 homes.",
    "ev_per_1000_households": f"Battery and fuel-cell electric vehicles (BITRE, latest release) per 1,000 homes ({CY} Census).",
    "est_fuel_spend_pct_of_median_income": "ESTIMATED yearly petrol and diesel spend per home as % of median household income. Assumes 11,100 km/yr at 11.1 L/100km (ABS SMVU 2020) and the latest AIP Adelaide pump prices.",
    "solar_estimate_unreliable": f"TRUE when CER systems exceed {CY} Census homes (growth estate or rural properties). Exclude from solar and battery rankings.",
    "fleet_skew": "TRUE when EV uptake is far above what income predicts and more cars are registered than households reported: dealer, rental or business fleets (e.g. postcodes 5000, 5031, 5094).",
    "fuel_estimate_unreliable": "TRUE for growth estates, fleet-skewed postcodes or at least 1.5x more registered cars than Census household cars. Exclude from fuel rankings.",
    "primary_barrier": "Main barrier to EV uptake: charger_access, home_charging, upfront_cost, none (not behind), other, or data_artefact.",
    "region": f"Region (ABS ASGS {SA4_YEAR} SA4 containing the postcode centroid): North, West, South, East & Hills (ABS Adelaide - Central and Hills), or Outside Greater Adelaide. Use for northern / western / southern / eastern suburbs and the Hills.",
    "sa4_name": f"ABS ASGS {SA4_YEAR} SA4 name for the region.",
    "census_year": "ABS Census year of the homes, renters and household income figures.",
    "seifa_year": "ABS SEIFA release year of seifa_score, irsad_decile and seifa_quintile.",
    "years_mismatch": "TRUE when census_year and seifa_year differ (a new Census arrives before its SEIFA): results that combine Census counts with SEIFA groupings mix two releases.",
    "distance_to_cbd_km": "Straight-line distance from the postcode centroid to the Adelaide GPO, km (centroid-based).",
    "distance_band": "Distance from the Adelaide GPO, centroid-based: 0-10 km, 10-20 km, 20+ km.",
    "ato_income_quintile": "Adelaide-relative fifth by ATO median taxable income (latest income year) among reliable postcodes the ATO published: 1 = lowest income, 5 = highest. NULL when household_rates_reliable or ato_income_available is FALSE.",
    "ato_median_taxable_income": f"Median taxable income per individual who lodged a tax return (ATO, latest income year). Fresher than Census median_income ({CY}, per household) but per person, not per household.",
    "ato_income_available": "FALSE when the ATO did not publish the postcode (200 lodgments or fewer).",
})

# COMMAND ----------
# MAGIC %md ## 4. Metric view - home-weighted measures, defined once
# MAGIC City-wide and quintile rates must be sums of counts over sums of homes. Defining them once here means Genie can't average
# MAGIC suburb rates by mistake.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE VIEW {G}.suburb_metrics
WITH METRICS
LANGUAGE YAML
COMMENT 'Home-weighted Green Divide measures over gold.suburb_profile. Filter household_rates_reliable = true for rankings and quintiles.'
AS $$
version: 0.1
source: {CATALOG}.{GOLD_SCHEMA}.suburb_profile
dimensions:
  - name: poa_code
    expr: poa_code
  - name: suburb_label
    expr: suburb_label
  - name: seifa_quintile
    expr: seifa_quintile
  - name: irsad_decile
    expr: irsad_decile
  - name: primary_barrier
    expr: primary_barrier
  - name: ato_income_quintile
    expr: ato_income_quintile
  - name: region
    expr: region
  - name: distance_band
    expr: distance_band
  - name: household_rates_reliable
    expr: household_rates_reliable
  - name: fuel_estimate_unreliable
    expr: fuel_estimate_unreliable
measures:
  - name: homes
    expr: SUM(occupied_dwellings)
  - name: postcodes
    expr: COUNT(1)
  - name: pct_homes_with_solar
    expr: ROUND(100 * SUM(LEAST(solar_systems_total, occupied_dwellings)) / SUM(occupied_dwellings), 1)
  - name: batteries_per_1000_homes
    expr: ROUND(1000 * SUM(batteries) / SUM(occupied_dwellings), 1)
  - name: evs_per_1000_homes
    expr: ROUND(1000 * SUM(ev_registrations) / SUM(occupied_dwellings), 1)
  - name: est_fuel_spend_per_home
    expr: ROUND(SUM(est_fuel_spend_per_home_per_year * occupied_dwellings) / SUM(occupied_dwellings), 0)
  - name: homes_behind_on_evs
    expr: SUM(households_behind)
  - name: homes_within_5km_fast_charger
    expr: ROUND(SUM(homes_within_5km_fast_est), 0)
  - name: ato_individuals
    expr: SUM(ato_individuals)
  - name: ato_average_taxable_income
    expr: ROUND(SUM(ato_average_taxable_income * ato_individuals) / SUM(ato_individuals), 0)
  - name: est_fuel_spend_pct_of_taxable_income
    expr: ROUND(100 * SUM(IF(ato_income_available, est_fuel_spend_per_home_per_year * occupied_dwellings, NULL)) / SUM(ato_average_taxable_income * ato_individuals), 1)
$$
""")

# COMMAND ----------
# MAGIC %md ## Checks

# COMMAND ----------
display(spark.sql(f"""SELECT seifa_quintile, homes, postcodes, pct_homes_with_solar, batteries_per_1000_homes, evs_per_1000_homes
                      FROM (SELECT seifa_quintile, MEASURE(homes) homes, MEASURE(postcodes) postcodes, MEASURE(pct_homes_with_solar) pct_homes_with_solar,
                                   MEASURE(batteries_per_1000_homes) batteries_per_1000_homes, MEASURE(evs_per_1000_homes) evs_per_1000_homes
                            FROM {G}.suburb_metrics WHERE household_rates_reliable GROUP BY seifa_quintile) ORDER BY seifa_quintile"""))
display(spark.sql(f"""SELECT ato_income_quintile, MEASURE(homes) homes, MEASURE(postcodes) postcodes, MEASURE(ato_average_taxable_income) avg_taxable_income,
                             MEASURE(pct_homes_with_solar) pct_homes_with_solar, MEASURE(batteries_per_1000_homes) batteries_per_1000_homes,
                             MEASURE(evs_per_1000_homes) evs_per_1000_homes
                      FROM {G}.suburb_metrics WHERE household_rates_reliable AND ato_income_quintile IS NOT NULL
                      GROUP BY ato_income_quintile ORDER BY ato_income_quintile"""))
display(spark.sql(f"SELECT primary_barrier, COUNT(*) postcodes, SUM(occupied_dwellings) homes FROM {G}.suburb_barrier_diagnosis GROUP BY 1 ORDER BY 3 DESC"))
display(spark.sql(f"""SELECT poa_code, suburb_label, ev_per_1000_households, ev_gap_per_1000, nearest_fast_charger_km, barrier_charger_access,
                             barrier_home_charging, barrier_upfront_cost, primary_barrier
                      FROM {G}.suburb_barrier_diagnosis WHERE poa_code IN ('5112','5113','5108','5114','5066','5031') ORDER BY poa_code"""))
display(spark.sql(f"""SELECT p.poa_code, p.suburb_label, p.occupied_dwellings, c.pct_area_within_5km_fast
                      FROM {G}.suburb_profile p JOIN {G}.fast_charger_coverage c USING (poa_code)
                      ORDER BY c.pct_area_within_5km_fast, p.occupied_dwellings DESC LIMIT 10"""))

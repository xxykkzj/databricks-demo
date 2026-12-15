# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - real-data medallion pipeline
# MAGIC All bronze tables retain source and ingestion metadata. No fallback data is permitted.

# COMMAND ----------
import datetime
import json
import re

import pandas as pd
from pyspark.sql import functions as F, types as T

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

VOL = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources"
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc)

with open(f"{VOL}/source_manifest.json", encoding="utf-8") as manifest_file:
    MANIFEST = json.load(manifest_file)

# The ABS release core() loaded (sources.py): labels below use these years; column names stay the same.
from sources import read_abs_release  # noqa: E402

ABS = read_abs_release(VOL)
CY, SY, AY = ABS["census_year"], ABS["seifa_year"], ABS["asgs_year"]
print(f"Census {CY}, SEIFA {SY}, ASGS {AY} ({ABS.get('census_source')})")


def source_for(name_fragment):
    matches = [entry for entry in MANIFEST if name_fragment.lower() in entry["name"].lower()]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one manifest match for {name_fragment!r}, found {len(matches)}")
    entry = matches[0]
    return f'{entry["publisher"]}; {entry["release"]}; {entry["source_url"]}'


def add_lineage(frame, source):
    return frame.withColumn("_source", F.lit(source)).withColumn("_ingested_at", F.lit(INGESTED_AT))


def save(frame, schema, table):
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"`{CATALOG}`.`{schema}`.`{table}`"
    )
    print(f"{schema}.{table}: {frame.count():,}")


# COMMAND ----------
# MAGIC %md ## Bronze

# COMMAND ----------
def read_census(table_code):
    return (
        spark.read.option("header", True).option("inferSchema", True)
        .csv([e for e in MANIFEST if e["name"] == f"ABS Census {table_code} POA"][0]["volume_path"])
    )


def with_poa_code(frame):
    # POA_CODE_<census year>, e.g. POA_CODE_2021 = 'POA5000'
    poa_column = [c for c in frame.columns if c.upper().startswith("POA_CODE")][0]
    return frame.withColumn("poa_code", F.regexp_replace(F.col(poa_column), "POA", ""))


g02, g34, g37, g62 = (with_poa_code(read_census(code)) for code in ("G02", "G34", "G37", "G62"))
census = (
    g02.select("poa_code", "Median_tot_hhd_inc_weekly", "Average_household_size")
    .join(
        g34.select(
            "poa_code", "Num_MVs_per_dweling_0_MVs", "Num_MVs_per_dweling_1_MVs",
            "Num_MVs_per_dweling_2_MVs", "Num_MVs_per_dweling_3_MVs",
            "Num_MVs_per_dweling_4mo_MVs", "Num_MVs_per_dweling_Tot",
        ),
        "poa_code",
    )
    .join(g37.select("poa_code", "Total_DS_Flat_apart", "Total_Total", "R_Tot_Total"), "poa_code")
    .join(g62.select("poa_code", "One_method_Car_as_driver_P", "One_method_Tot_one_method_P"), "poa_code")
)
save(add_lineage(census, source_for("ABS Census G02 POA")), BRONZE, "abs_census_poa")


# COMMAND ----------
# The ABS workbook, or (if ABS was down) the South Australian extract of its Table 1 from data/snapshots.
seifa_path = [e for e in MANIFEST if e["name"] == "ABS SEIFA POA indexes"][0]["volume_path"]
if seifa_path.endswith(".csv"):
    seifa_pdf = pd.read_csv(seifa_path, dtype={"poa_code": str})
else:
    seifa_pdf = pd.read_excel(
        seifa_path, sheet_name="Table 1", skiprows=5,
        header=None, engine="openpyxl",
    )[[0, 1, 2, 3, 4]]
    seifa_pdf.columns = ["poa_code", "irsd_score", "irsd_decile", "irsad_score", "irsad_decile"]
seifa_pdf = seifa_pdf[pd.to_numeric(seifa_pdf["poa_code"], errors="coerce").notna()].copy()
seifa_pdf["poa_code"] = seifa_pdf["poa_code"].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(4)
for column in ("irsd_score", "irsd_decile", "irsad_score", "irsad_decile"):
    seifa_pdf[column] = pd.to_numeric(seifa_pdf[column], errors="coerce")
seifa = spark.createDataFrame(seifa_pdf.dropna(subset=["irsad_score"]))
save(add_lineage(seifa, source_for("ABS SEIFA POA indexes")), BRONZE, "abs_seifa_poa")


# COMMAND ----------
bitre = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{VOL}/bitre/rva_latest_poa_motive.csv")
    .withColumnRenamed("registered_postcode", "poa_code")
    .withColumn("poa_code", F.lpad(F.col("poa_code").cast("string"), 4, "0"))
    .withColumn("no_vehicles", F.col("no_vehicles").cast("long"))
)
save(add_lineage(bitre, source_for("registered postcode")), BRONZE, "bitre_vehicles_poa")
print("BITRE motive_power values:")
display(bitre.select("motive_power").distinct().orderBy("motive_power"))


# COMMAND ----------
def cer_long(path, value_name, column_phrase):
    wide = pd.read_csv(path, dtype={0: str})
    postcode_column = wide.columns[0]
    month_columns = [column for column in wide.columns if column_phrase in column and re.match(r"^[A-Z][a-z]{2} \d{4}", column)]
    long = wide.melt(
        id_vars=[postcode_column], value_vars=month_columns,
        var_name="month_label", value_name=value_name,
    )
    long["postcode"] = long[postcode_column].astype(str).str.zfill(4)
    long["install_month"] = pd.to_datetime(long["month_label"].str[:8], format="%b %Y").dt.date
    long[value_name] = pd.to_numeric(long[value_name].astype(str).str.replace(",", ""), errors="coerce").fillna(0)
    return long[["postcode", "install_month", value_name]]


installations = cer_long(
    f"{VOL}/cer/sgu_solar_installations_2011_present.csv",
    "installations", "Installation Quantity",
)
capacity = cer_long(
    f"{VOL}/cer/sgu_solar_capacity_2011_present.csv",
    "capacity_kw", "Rated Power Output in kW",
)
cer_pdf = installations.merge(capacity, on=["postcode", "install_month"], how="outer").fillna(0)
cer = spark.createDataFrame(cer_pdf)
cer_source = source_for("solar installations 2011") + " | " + source_for("solar capacity 2011")
save(add_lineage(cer, cer_source), BRONZE, "cer_solar_postcode")


# COMMAND ----------
geo_json = spark.read.option("multiline", True).json(f"{VOL}/geo/poa_points_sa.geojson")
poa_points = geo_json.select(F.explode("features").alias("feature")).select(
    F.col("feature.properties.poa_code").alias("poa_code"),
    F.col("feature.geometry.coordinates")[0][1].cast("double").alias("latitude"),
    F.col("feature.geometry.coordinates")[0][0].cast("double").alias("longitude"),
)
suburb_names = (
    spark.read.option("header", True).csv(f"{VOL}/geo/sa_suburbs.csv")
    .select(F.lpad("postcode", 4, "0").alias("poa_code"), F.initcap("suburb").alias("suburb"))
    .groupBy("poa_code")
    .agg(F.concat_ws(", ", F.sort_array(F.collect_set("suburb"))).alias("suburb_label"))
)
save(add_lineage(suburb_names, source_for("South Australian suburbs")), BRONZE, "sa_suburb_names")
geo = poa_points.join(suburb_names, "poa_code", "left")
save(add_lineage(geo, source_for("representative points")), BRONZE, "poa_centroids_sa")

with open(f"{VOL}/geo/poa_boundaries_sa.geojson", encoding="utf-8") as boundary_file:
    boundary_payload = json.load(boundary_file)
boundary_rows = [
    (
        str(feature["properties"]["poa_code"]),
        str(feature["properties"]["poa_name"]),
        json.dumps(feature["geometry"], separators=(",", ":")),
    )
    for feature in boundary_payload["features"]
]
poa_boundaries = spark.createDataFrame(
    boundary_rows,
    "poa_code string, poa_name string, boundary_geojson string",
)
save(add_lineage(poa_boundaries, source_for("generalized POA polygons")), BRONZE, "poa_boundaries_sa")


# COMMAND ----------
with open(f"{VOL}/ocm/chargers_sa.json", encoding="utf-8") as ocm_file:
    ocm_payload = json.load(ocm_file)

ocm_rows = []
for poi in ocm_payload:
    address = poi.get("AddressInfo") or {}
    latitude, longitude = address.get("Latitude"), address.get("Longitude")
    if latitude is None or longitude is None or not (-38.2 <= latitude <= -25.8 and 128.8 <= longitude <= 141.1):
        continue
    power_values = [float(connection["PowerKW"]) for connection in (poi.get("Connections") or []) if connection.get("PowerKW")]
    maximum_power = max(power_values, default=None)
    ocm_rows.append(
        (int(poi["ID"]), address.get("Title"), float(latitude), float(longitude), maximum_power,
         bool(maximum_power is not None and maximum_power >= 50), address.get("Town"),
         address.get("StateOrProvince"), str(address.get("Postcode") or ""))
    )

ocm_schema = "ocm_id long, title string, latitude double, longitude double, max_power_kw double, is_fast_charger boolean, town string, state string, postcode string"
ocm = spark.createDataFrame(ocm_rows, ocm_schema)
if not ocm_rows:
    raise RuntimeError("No South Australian Open Charge Map records survived validation")
save(add_lineage(ocm, source_for("Open Charge Map")), BRONZE, "ocm_chargers")

# Fast chargers (any connector >= 50 kW) within 75 km of the Adelaide GPO: the set the map, buffers and coverage use.
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.fast_charger_locations
COMMENT 'Verified South Australian Open Charge Map locations with at least one connector rated 50 kW or above, within 75 km of the Adelaide GPO.'
AS SELECT ocm_id, title, latitude, longitude, max_power_kw, town, trim(postcode) AS postcode
FROM `{CATALOG}`.`{BRONZE}`.ocm_chargers
WHERE is_fast_charger
  AND 2 * 6371 * asin(sqrt(pow(sin(radians(latitude + 34.9285) / 2), 2)
      + cos(radians(latitude)) * cos(radians(-34.9285)) * pow(sin(radians(longitude - 138.6007) / 2), 2))) <= 75
""")


# COMMAND ----------
# MAGIC %md ## Silver

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.`census_poa` AS
SELECT poa_code,
  CAST(Median_tot_hhd_inc_weekly AS INT) AS median_income,
  CAST(Average_household_size AS DOUBLE) AS avg_household_size,
  CAST(Total_Total AS INT) AS occupied_dwellings,
  CAST(Total_Total AS INT) AS households_total,
  CAST(R_Tot_Total AS INT) AS renter_dwellings,
  ROUND(100.0 * R_Tot_Total / NULLIF(Total_Total, 0), 1) AS pct_renters,
  CAST(Total_DS_Flat_apart AS INT) AS apartment_dwellings,
  ROUND(100.0 * Total_DS_Flat_apart / NULLIF(Total_Total, 0), 1) AS pct_apartments,
  ROUND((Num_MVs_per_dweling_1_MVs + 2 * Num_MVs_per_dweling_2_MVs
    + 3 * Num_MVs_per_dweling_3_MVs + 4 * Num_MVs_per_dweling_4mo_MVs)
    / NULLIF(Num_MVs_per_dweling_Tot, 0), 2) AS cars_per_dwelling,
  ROUND(100.0 * One_method_Car_as_driver_P / NULLIF(One_method_Tot_one_method_P, 0), 1) AS pct_car_commute
FROM `{CATALOG}`.`{BRONZE}`.`abs_census_poa`
WHERE poa_code BETWEEN '5000' AND '5999'
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.`seifa_poa` AS
SELECT poa_code, CAST(irsad_score AS INT) AS seifa_score,
  CAST(irsd_score AS INT) AS irsd_score, CAST(irsad_decile AS INT) AS irsad_decile
FROM `{CATALOG}`.`{BRONZE}`.`abs_seifa_poa`
WHERE poa_code BETWEEN '5000' AND '5999'
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.`solar_poa` AS
WITH latest AS (SELECT MAX(install_month) AS latest_month FROM `{CATALOG}`.`{BRONZE}`.`cer_solar_postcode`)
SELECT postcode AS poa_code,
  SUM(installations) AS solar_installations,
  SUM(capacity_kw) AS solar_capacity_kw,
  SUM(CASE WHEN install_month > ADD_MONTHS(latest_month, -12) THEN installations ELSE 0 END) AS solar_installs_last_12m
FROM `{CATALOG}`.`{BRONZE}`.`cer_solar_postcode` CROSS JOIN latest
WHERE postcode BETWEEN '5000' AND '5999'
GROUP BY postcode
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{SILVER}`.`ev_poa` AS
SELECT poa_code, SUM(no_vehicles) AS ev_registrations
FROM `{CATALOG}`.`{BRONZE}`.`bitre_vehicles_poa`
WHERE state_abb = 'SA' AND motive_power = 'BEV/FCEV'
GROUP BY poa_code
""")


# COMMAND ----------
centroids = spark.table(f"`{CATALOG}`.`{BRONZE}`.`poa_centroids_sa`").select("poa_code", "latitude", "longitude")
fast_chargers = spark.table(f"`{CATALOG}`.`{BRONZE}`.`ocm_chargers`").filter("is_fast_charger").select(
    F.col("latitude").alias("charger_latitude"), F.col("longitude").alias("charger_longitude")
)
all_chargers = spark.table(f"`{CATALOG}`.`{BRONZE}`.`ocm_chargers`").select(
    F.col("latitude").alias("charger_latitude"), F.col("longitude").alias("charger_longitude")
)


def haversine(latitude, longitude, other_latitude, other_longitude):
    delta_latitude = F.radians(other_latitude - latitude)
    delta_longitude = F.radians(other_longitude - longitude)
    value = (
        F.sin(delta_latitude / 2) ** 2
        + F.cos(F.radians(latitude)) * F.cos(F.radians(other_latitude)) * F.sin(delta_longitude / 2) ** 2
    )
    return F.lit(6371.0) * 2 * F.asin(F.sqrt(value))


def nearest_distance(chargers, output_column):
    if chargers.limit(1).count() == 0:
        return spark.createDataFrame([], "poa_code string, " + output_column + " double")
    return (
        centroids.crossJoin(F.broadcast(chargers))
        .withColumn("distance_km", haversine(F.col("latitude"), F.col("longitude"), F.col("charger_latitude"), F.col("charger_longitude")))
        .groupBy("poa_code").agg(F.min("distance_km").alias(output_column))
    )


charger_distance = nearest_distance(fast_chargers, "nearest_fast_charger_km").join(
    nearest_distance(all_chargers, "nearest_any_charger_km"), "poa_code", "full"
)
save(charger_distance, SILVER, "charger_distance_poa")


# COMMAND ----------
# MAGIC %md ## Gold

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW joined_energy_equity AS
SELECT c.poa_code,
  COALESCE(g.suburb_label, CONCAT('POA ', c.poa_code)) AS suburb_label,
  s.seifa_score, s.irsad_decile, c.median_income, c.pct_renters, c.pct_apartments,
  c.pct_car_commute, c.occupied_dwellings,
  COALESCE(sol.solar_installations, 0) AS solar_installations,
  COALESCE(sol.solar_capacity_kw, 0.0) AS solar_capacity_kw,
  COALESCE(sol.solar_installs_last_12m, 0) AS solar_installs_last_12m,
  COALESCE(ev.ev_registrations, 0) AS ev_registrations,
  ch.nearest_fast_charger_km,
  g.latitude, g.longitude,
  ROUND(6371.0 * 2 * ASIN(SQRT(
    POWER(SIN(RADIANS(g.latitude - (-34.9285)) / 2), 2)
    + COS(RADIANS(-34.9285)) * COS(RADIANS(g.latitude))
    * POWER(SIN(RADIANS(g.longitude - 138.6007) / 2), 2)
  )), 2) AS distance_to_cbd_km,
  ROUND(COALESCE(sol.solar_installations, 0) / NULLIF(c.occupied_dwellings, 0), 4) AS solar_penetration,
  ROUND(1000.0 * COALESCE(ev.ev_registrations, 0) / NULLIF(c.occupied_dwellings, 0), 2) AS ev_per_1000_households
FROM `{CATALOG}`.`{SILVER}`.`census_poa` c
JOIN `{CATALOG}`.`{SILVER}`.`seifa_poa` s ON c.poa_code = s.poa_code
LEFT JOIN `{CATALOG}`.`{SILVER}`.`solar_poa` sol ON c.poa_code = sol.poa_code
LEFT JOIN `{CATALOG}`.`{SILVER}`.`ev_poa` ev ON c.poa_code = ev.poa_code
LEFT JOIN `{CATALOG}`.`{SILVER}`.`charger_distance_poa` ch ON c.poa_code = ch.poa_code
JOIN `{CATALOG}`.`{BRONZE}`.`poa_centroids_sa` g ON c.poa_code = g.poa_code
WHERE c.poa_code BETWEEN '5000' AND '5199' AND c.occupied_dwellings > 50
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity`
COMMENT 'Adelaide POA energy equity. Score: 30% disadvantage, 15% renters, 10% apartments, 15% low solar, 10% low EV uptake, 10% car commuting, 10% fast-charger distance; missing charger distance receives maximum charger need without replacing the published NULL.'
AS
WITH bounds AS (
  SELECT *,
    MIN(seifa_score) OVER () seifa_min, MAX(seifa_score) OVER () seifa_max,
    MIN(pct_renters) OVER () renters_min, MAX(pct_renters) OVER () renters_max,
    MIN(pct_apartments) OVER () apartments_min, MAX(pct_apartments) OVER () apartments_max,
    MIN(solar_penetration) OVER () solar_min, MAX(solar_penetration) OVER () solar_max,
    MIN(ev_per_1000_households) OVER () ev_min, MAX(ev_per_1000_households) OVER () ev_max,
    MIN(pct_car_commute) OVER () car_min, MAX(pct_car_commute) OVER () car_max,
    MIN(nearest_fast_charger_km) OVER () charger_min, MAX(nearest_fast_charger_km) OVER () charger_max
  FROM joined_energy_equity
), scored AS (
  SELECT poa_code, suburb_label, seifa_score, irsad_decile, median_income, pct_renters,
    pct_apartments, pct_car_commute, occupied_dwellings, solar_installations,
    solar_capacity_kw, solar_installs_last_12m, ev_registrations, ev_per_1000_households,
    ROUND(nearest_fast_charger_km, 2) AS nearest_fast_charger_km,
    latitude, longitude, distance_to_cbd_km, solar_penetration,
    ROUND(100 * (
      0.30 * (1 - (seifa_score - seifa_min) / NULLIF(seifa_max - seifa_min, 0))
      + 0.15 * ((pct_renters - renters_min) / NULLIF(renters_max - renters_min, 0))
      + 0.10 * ((pct_apartments - apartments_min) / NULLIF(apartments_max - apartments_min, 0))
      + 0.15 * (1 - (solar_penetration - solar_min) / NULLIF(solar_max - solar_min, 0))
      + 0.10 * (1 - (ev_per_1000_households - ev_min) / NULLIF(ev_max - ev_min, 0))
      + 0.10 * ((pct_car_commute - car_min) / NULLIF(car_max - car_min, 0))
      + 0.10 * CASE WHEN nearest_fast_charger_km IS NULL THEN 1.0
          ELSE (nearest_fast_charger_km - charger_min) / NULLIF(charger_max - charger_min, 0) END
    ), 1) AS equity_need_score
  FROM bounds
)
SELECT *, RANK() OVER (ORDER BY equity_need_score DESC) <= 40 AS is_priority_suburb
FROM scored
""")

spark.sql(f"""
CREATE OR REPLACE TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity_map`
COMMENT 'Governed Adelaide energy-equity spatial layer using official ABS ASGS {AY} generalized POA polygons. Suitable for Databricks spatial SQL, QGIS and web-map clients.'
AS
SELECT e.*,
  ST_SetSRID(ST_GeomFromGeoJSON(b.boundary_geojson), 4326) AS boundary_geometry,
  b.boundary_geojson
FROM `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity` e
JOIN `{CATALOG}`.`{BRONZE}`.`poa_boundaries_sa` b USING (poa_code)
""")

column_comments = {
    "poa_code": f"ABS {AY} Postal Area code (postcode approximation).",
    "suburb_label": "ABS Postal Area name or fallback POA label.",
    "seifa_score": f"SEIFA {SY} IRSAD score; lower values indicate greater disadvantage.",
    "irsad_decile": "National IRSAD decile from 1 (lowest) to 10 (highest).",
    "median_income": f"Median total household weekly income in Australian dollars, {CY} Census.",
    "pct_renters": "Percentage of occupied dwellings that are rented.",
    "pct_apartments": "Percentage of occupied dwellings that are flats or apartments.",
    "pct_car_commute": "Percentage of one-method commuters who travelled as a car driver.",
    "occupied_dwellings": f"Occupied private dwellings in the {CY} Census.",
    "solar_installations": "Cumulative CER SGU solar installations from January 2011 to the latest release month.",
    "solar_capacity_kw": "Cumulative CER SGU solar rated capacity in kilowatts from January 2011.",
    "solar_installs_last_12m": "CER SGU solar installations in the latest twelve reported months.",
    "ev_registrations": "BITRE battery/fuel-cell electric registered vehicles.",
    "ev_per_1000_households": "Battery/fuel-cell electric vehicles per 1,000 occupied dwellings.",
    "nearest_fast_charger_km": "Haversine distance to nearest OCM charger with connector power at least 50 kW; NULL when unavailable.",
    "latitude": "Latitude of the ABS POA representative point.",
    "longitude": "Longitude of the ABS POA representative point.",
    "distance_to_cbd_km": "Haversine distance to Adelaide GPO (-34.9285, 138.6007).",
    "solar_penetration": "Cumulative SGU solar installations divided by occupied dwellings.",
    "equity_need_score": "0-100 composite energy-equity need score using the documented table weights.",
    "is_priority_suburb": "True for the forty highest equity-need scores.",
}
for column, comment in column_comments.items():
    escaped = comment.replace("'", "''")
    spark.sql(f"ALTER TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity` ALTER COLUMN `{column}` COMMENT '{escaped}'")

spark.sql(f"ALTER TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity_map` ALTER COLUMN boundary_geometry COMMENT 'Official ABS ASGS {AY} generalized POA boundary as GEOMETRY in EPSG:4326.'")
spark.sql(f"ALTER TABLE `{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity_map` ALTER COLUMN boundary_geojson COMMENT 'Official ABS generalized POA boundary serialized as GeoJSON for web clients.'")

display(spark.table(f"`{CATALOG}`.`{GOLD_SCHEMA}`.`suburb_energy_equity`").orderBy(F.desc("equity_need_score")))

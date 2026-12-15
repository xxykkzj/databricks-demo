# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - taxable income by postcode (ATO Taxation Statistics)
# MAGIC A fresher income layer next to the Census: the Australian Taxation Office's taxable income by postcode for the newest
# MAGIC income year on data.gov.au (2023-24 when this was written), with the yearly series back to 2013-14.
# MAGIC
# MAGIC | Table | Grain | What it holds |
# MAGIC |---|---|---|
# MAGIC | `bronze.ato_taxable_income_poa_yearly` | SA postcode x income year | ATO Table 8: individuals, median and average taxable income |
# MAGIC | `bronze.ato_selected_items_poa` | SA postcode | ATO Table 25: salary, rent, business income, deductions, tax, super (latest year) |
# MAGIC | `gold.suburb_income` | Adelaide postcode | the latest-year measures the profile, metric view and Genie use |
# MAGIC
# MAGIC What it measures: **individuals who lodged a tax return**, not households. A two-earner home counts as two people, and people
# MAGIC who don't lodge are not counted. The ATO only publishes a postcode when it had more than 200 lodgments; those postcodes are
# MAGIC marked `ato_income_available = false`, never filled in. Licence: Creative Commons Attribution 2.5 Australia (ATO, data.gov.au).

# COMMAND ----------
import datetime
import json
import os
import re

import pandas as pd
from pyspark.sql import functions as F

from sources import ATO_TABLES, ato_income

try:
    dbutils.widgets.text("catalog", "")
    dbutils.widgets.text("schema_prefix", "")
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    CATALOG = dbutils.widgets.get("catalog").strip()
    PREFIX = dbutils.widgets.get("schema_prefix").strip()
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    CATALOG, PREFIX, SOURCE_MODE = "", "", "download"
if not CATALOG:
    raise ValueError("Set the 'catalog' parameter to an existing Unity Catalog catalog.")
BRONZE, GOLD_SCHEMA = f"{PREFIX}bronze", f"{PREFIX}gold"
B, G = f"`{CATALOG}`.`{BRONZE}`", f"`{CATALOG}`.`{GOLD_SCHEMA}`"
RAW = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources"

if SOURCE_MODE == "download":
    manifest = ato_income(RAW)
elif not os.path.exists(f"{RAW}/ato/ato_manifest.json"):
    raise RuntimeError(f"{RAW}/ato/ato_manifest.json not found. Run scripts/fetch_sources.py and upload the folder (see README).")
else:
    manifest = json.load(open(f"{RAW}/ato/ato_manifest.json", encoding="utf-8"))
INCOME_YEAR = manifest["income_year"]
SOURCE = f'{manifest["publisher"]}; {manifest["dataset"]}; {manifest["dataset_url"]}; {manifest["licence"]}'
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc)
print(f"{manifest['dataset']} (income year {INCOME_YEAR}), {manifest['licence']}")


def save(pdf, table, comment):
    frame = spark.createDataFrame(pdf).withColumn("_source", F.lit(SOURCE)).withColumn("_ingested_at", F.lit(INGESTED_AT))
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{B}.`{table}`")
    spark.sql(f"COMMENT ON TABLE {B}.`{table}` IS '{comment}'")
    print(f"{BRONZE}.{table}: {frame.count():,}")


def numeric(series):
    # 'na' = not published (privacy: 200 lodgments or fewer).
    return pd.to_numeric(series.replace({"na": None}), errors="coerce")

# COMMAND ----------
# MAGIC %md ## Bronze: ATO Table 8 (yearly median and average taxable income) and Table 25 (selected items)

# COMMAND ----------
t8 = pd.read_excel(f"{RAW}/{ATO_TABLES['Individuals - Table 8']}", sheet_name="Table 8", header=1, engine="openpyxl", dtype=object)
t8.columns = [str(c).strip() for c in t8.columns]
state_col, postcode_col = t8.columns[0], t8.columns[1]
t8 = t8[t8[state_col].astype(str).str.strip() == "SA"]
long_rows = []
for column in t8.columns[2:]:
    match = re.match(r"(Individuals|Median|Average)\d?\s.*?(\d{4})[–-](\d{2})", column, flags=re.S)
    if not match:
        raise RuntimeError(f"Unexpected ATO Table 8 column: {column!r}")
    measure, year = match.group(1).lower(), f"{match.group(2)}-{match.group(3)}"
    long_rows.append(pd.DataFrame({"poa_code": t8[postcode_col].astype(str).str.zfill(4), "income_year": year,
                                   "measure": measure, "value": numeric(t8[column])}))
yearly = (pd.concat(long_rows).pivot_table(index=["poa_code", "income_year"], columns="measure", values="value", aggfunc="first")
            .reset_index().rename(columns={"median": "median_taxable_income", "average": "average_taxable_income"}))
yearly.columns.name = None
yearly = yearly.dropna(subset=["individuals", "median_taxable_income", "average_taxable_income"], how="all")
for column in ("individuals", "median_taxable_income", "average_taxable_income"):
    yearly[column] = yearly[column].map(lambda v: None if pd.isna(v) else int(v)).astype(object)
save(yearly[["poa_code", "income_year", "individuals", "median_taxable_income", "average_taxable_income"]],
     "ato_taxable_income_poa_yearly",
     "ATO Taxation Statistics Individuals Table 8: individuals, median and average taxable income by South Australian postcode and income year (2003-04, 2013-14 onwards). Postcodes with 200 lodgments or fewer are not published. CC BY 2.5 AU.")


def snake(header):
    text = re.sub(r"(?<=[a-z])\d", "", str(header).strip())          # drop footnote digits (e.g. 'Median3')
    count = bool(re.search(r"no\.\s*$", text))
    text = re.sub(r"\s*(no\.|\$)\s*$", "", text).replace("or loss", "").lower()
    text = re.sub(r"[^a-z0-9]+", "_", text).strip("_")
    return f"count_{text}" if count else text


t25 = pd.read_excel(f"{RAW}/{ATO_TABLES['Individuals - Table 25']}", sheet_name="Table 25", header=1, engine="openpyxl", dtype=object)
t25.columns = [snake(c) for c in t25.columns]
if "postcode" not in t25.columns or "median_taxable_income" not in t25.columns:
    raise RuntimeError(f"Unexpected ATO Table 25 columns: {list(t25.columns)}")
t25["postcode"] = t25["postcode"].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(4)
t25 = t25[t25["postcode"].str.match(r"^5\d{3}$")].rename(columns={"postcode": "poa_code"})
for column in t25.columns[1:]:
    t25[column] = numeric(t25[column]).astype("float64")
t25.insert(1, "income_year", INCOME_YEAR)
save(t25, "ato_selected_items_poa",
     f"ATO Taxation Statistics Individuals Table 25: selected items (taxable income, salary or wages, net rent, total income, deductions, business income, net tax, super balance) by South Australian postcode, {INCOME_YEAR} income year. Proportion columns are shares 0-1. CC BY 2.5 AU.")

# COMMAND ----------
# MAGIC %md ## Gold: `gold.suburb_income` (one row per Adelaide postcode in the profile)

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {G}.suburb_income
COMMENT 'ATO taxable income by Adelaide postcode, {INCOME_YEAR} income year (Taxation Statistics Tables 8 and 25, data.gov.au, CC BY 2.5 AU). Measures individuals who lodged a tax return, not households. ato_income_available = false where the ATO did not publish the postcode (200 lodgments or fewer); values are left NULL, never imputed.'
AS WITH y AS (SELECT * FROM {B}.ato_taxable_income_poa_yearly),
latest AS (SELECT * FROM y WHERE income_year = '{INCOME_YEAR}'),
base AS (SELECT * FROM y WHERE income_year = '2013-14'),
census AS (SELECT * FROM y WHERE income_year = '2020-21')
SELECT e.poa_code,
       '{INCOME_YEAR}' AS ato_income_year,
       latest.individuals AS ato_individuals,
       latest.median_taxable_income AS ato_median_taxable_income,
       latest.average_taxable_income AS ato_average_taxable_income,
       CAST(t.median_salary_or_wages AS INT) AS ato_median_salary_wages,
       ROUND(100 * t.proportion_with_salary_or_wages, 0) AS ato_pct_with_salary_wages,
       ROUND(100 * t.proportion_with_net_rent, 0) AS ato_pct_with_net_rent,
       ROUND(100 * t.proportion_with_total_business_income, 0) AS ato_pct_with_business_income,
       CAST(t.median_total_deductions AS INT) AS ato_median_total_deductions,
       CAST(t.median_net_tax AS INT) AS ato_median_net_tax,
       CAST(t.median_super_total_accounts_balance AS INT) AS ato_median_super_balance,
       census.median_taxable_income AS ato_median_taxable_income_2020_21,
       base.median_taxable_income AS ato_median_taxable_income_2013_14,
       ROUND(100 * (latest.median_taxable_income / base.median_taxable_income - 1), 1) AS ato_median_income_growth_pct_since_2013_14,
       latest.median_taxable_income IS NOT NULL AS ato_income_available
FROM {G}.suburb_energy_equity e
LEFT JOIN latest USING (poa_code)
LEFT JOIN base USING (poa_code)
LEFT JOIN census USING (poa_code)
LEFT JOIN {B}.ato_selected_items_poa t USING (poa_code)
""")
COMMENTS = {
    "ato_income_year": "ATO income year of the latest measures (1 July to 30 June).",
    "ato_individuals": "Individuals who lodged a tax return with this postcode (ATO). Not households or residents.",
    "ato_median_taxable_income": "Median taxable income per individual who lodged, latest ATO income year. The fresher income measure (Census median_income is per household, from the Census year in census_year).",
    "ato_average_taxable_income": "Average (mean) taxable income per individual who lodged, latest ATO income year. Pulled up by high earners; prefer the median.",
    "ato_median_salary_wages": "Median salary or wages among individuals with salary or wages, latest ATO income year.",
    "ato_pct_with_salary_wages": "Percent of individuals who reported salary or wages.",
    "ato_pct_with_net_rent": "Percent of individuals who reported net rent (own an investment property). A wealth signal.",
    "ato_pct_with_business_income": "Percent of individuals who reported business income.",
    "ato_median_total_deductions": "Median total deductions claimed, all individuals (zeros included).",
    "ato_median_net_tax": "Median net tax among individuals with net tax.",
    "ato_median_super_balance": "Median total superannuation account balance among individuals with an account.",
    "ato_median_taxable_income_2020_21": "Median taxable income in 2020-21, the income year closest to the 2021 Census.",
    "ato_median_taxable_income_2013_14": "Median taxable income in 2013-14 (start of the ATO yearly series).",
    "ato_median_income_growth_pct_since_2013_14": "Percent change in median taxable income from 2013-14 to the latest year. Nominal dollars (not adjusted for inflation).",
    "ato_income_available": "FALSE when the ATO did not publish the postcode (200 lodgments or fewer). Exclude from income rankings and quintiles.",
}
for column, text in COMMENTS.items():
    escaped = text.replace("'", "\\'")
    spark.sql(f"ALTER TABLE {G}.suburb_income ALTER COLUMN {column} COMMENT '{escaped}'")

display(spark.sql(f"""SELECT COUNT(*) postcodes, SUM(CAST(ato_income_available AS INT)) published,
                             PERCENTILE(ato_median_taxable_income, 0.5) median_of_medians, MIN(ato_median_taxable_income) lowest,
                             MAX(ato_median_taxable_income) highest FROM {G}.suburb_income"""))
display(spark.sql(f"SELECT * FROM {G}.suburb_income WHERE NOT ato_income_available"))

# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - download real public sources
# MAGIC Downloads every raw input to the Unity Catalog Volume (download code: `sources.py`). Any failed source stops the run.
# MAGIC In `volume` source mode it only checks the files uploaded by `scripts/fetch_sources.py`.
# MAGIC `census_year` = `latest` (default) loads the newest Census on the ABS DataPacks page, with the matching SEIFA and ABS boundaries;
# MAGIC `abs_release.json` in the volume records what was loaded. If ABS is down, the 2021 Census and SEIFA come from the snapshot
# MAGIC in the repo (`data/snapshots`); `_source` says so.

# COMMAND ----------
import datetime
import json
import os
import shutil
import tempfile
import urllib.parse
import urllib.request
import zipfile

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

BRONZE_SCHEMA = BRONZE
VOLUME = "raw_sources"
VOL = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{VOLUME}"
INGESTED_AT = datetime.datetime.now(datetime.timezone.utc).isoformat()

for schema in (BRONZE, SILVER, GOLD_SCHEMA):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{schema}`")
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS `{CATALOG}`.`{BRONZE_SCHEMA}`.`{VOLUME}` "
    "COMMENT 'Raw official public sources for Adelaide Green Divide'"
)



# COMMAND ----------
import urllib.error

from sources import check_manifest, core

try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    dbutils.widgets.text("secret_scope", "green_divide")
    dbutils.widgets.dropdown("abs_source", "auto", ["auto", "snapshot"])
    dbutils.widgets.text("data_dir", "")
    dbutils.widgets.text("census_year", "latest")
    SOURCE_MODE = dbutils.widgets.get("source_mode")
    SECRET_SCOPE = dbutils.widgets.get("secret_scope").strip() or "green_divide"
    ABS_SOURCE = dbutils.widgets.get("abs_source")
    DATA_DIR = dbutils.widgets.get("data_dir").strip()
    CENSUS_YEAR = dbutils.widgets.get("census_year").strip() or "latest"
except Exception:
    SOURCE_MODE, SECRET_SCOPE, ABS_SOURCE, DATA_DIR, CENSUS_YEAR = "download", "green_divide", "auto", "", "latest"
# 2021 Census + SEIFA 2021 fallback (used only if ABS is down, or abs_source=snapshot): data/snapshots in the repo.
SNAPSHOT_DIR = f"{DATA_DIR}/snapshots" if DATA_DIR else None

if SOURCE_MODE == "volume":
    # Files were downloaded on a laptop by scripts/fetch_sources.py and uploaded to this volume (e.g. Free Edition).
    manifest = check_manifest(VOL)
    print(f"Volume mode: {len(manifest)} uploaded source files found in {VOL}")
else:
    # Open Charge Map needs a free API key, stored as a Databricks secret.
    try:
        ocm_api_key = dbutils.secrets.get(scope=SECRET_SCOPE, key="ocm_api_key")
    except Exception as error:
        raise RuntimeError(
            f"Missing secret {SECRET_SCOPE}/ocm_api_key (a free key from https://openchargemap.org/site/develop/api). "
            f"Create it with: databricks secrets create-scope {SECRET_SCOPE}; "
            f"databricks secrets put-secret {SECRET_SCOPE} ocm_api_key   (or run ./deploy.sh, which prompts for it)"
        ) from error
    try:
        manifest = core(VOL, ocm_api_key, abs_source=ABS_SOURCE, snapshot_dir=SNAPSHOT_DIR, census_year=CENSUS_YEAR)
    except urllib.error.HTTPError as error:
        if error.code >= 500:
            raise RuntimeError(
                f"{error.url} returned HTTP {error.code}: the publisher's site is down (ABS, for example, has maintenance "
                "windows). Nothing is wrong with your setup: re-run the setup job later "
                "(databricks bundle run green_divide_setup, or Run now on the job page).") from error
        raise

from sources import read_abs_release

print("ABS release loaded:", json.dumps(read_abs_release(VOL)))
display(spark.createDataFrame(manifest))

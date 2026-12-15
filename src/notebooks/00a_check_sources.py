# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - can this workspace reach the public sources?
# MAGIC Runs first in the setup job. In `download` mode it checks every source domain and fails with a clear message if any is
# MAGIC unreachable (Databricks Free Edition, for example, only allows a limited set of internet domains). Then use `volume` mode:
# MAGIC download on your laptop with `scripts/fetch_sources.py` and upload (see README, "Try it at home on Free Edition").

# COMMAND ----------
import urllib.error
import urllib.request

from sources import CHECK_OPTIONAL, CHECK_URLS

try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    SOURCE_MODE = "download"

if SOURCE_MODE == "volume":
    dbutils.notebook.exit("volume mode: sources come from the uploaded volume; no internet check needed")

results = []
for name, url in CHECK_URLS.items():
    try:
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=30) as response:
            results.append((name, url, str(response.status), "reachable"))
    except urllib.error.HTTPError as error:
        # The server answered: the domain is reachable (some sites refuse bare home pages).
        results.append((name, url, str(error.code), "reachable" if error.code < 500 else f"server error {error.code}"))
    except Exception as error:
        results.append((name, url, "-", f"unreachable: {type(error).__name__}: {str(error)[:120]}"))

display(spark.createDataFrame(results, "source string, url string, http_status string, result string"))
bad = [r for r in results if r[3] != "reachable" and r[0] not in CHECK_OPTIONAL]
for r in results:
    if r[3] != "reachable" and r[0] in CHECK_OPTIONAL:
        print(f"Note: {r[0]} is {r[3]}. download_sources will use the 2021 Census and SEIFA snapshot in data/snapshots if ABS is still down.")
if bad:
    raise RuntimeError(
        "This workspace can't reach: " + "; ".join(f"{r[0]} ({r[3]})" for r in bad)
        + ". If the workspace restricts internet access (e.g. Databricks Free Edition), deploy with source_mode=volume: "
          "./deploy.sh --target free --catalog <catalog>  (downloads on your laptop and uploads to the volume). "
          "If a site is only temporarily down (e.g. ABS maintenance), re-run the setup job later.")

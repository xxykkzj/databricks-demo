"""
Every public download Adelaide Green Divide needs, in one place (Python standard library only).

Used two ways, writing the same files and folder layout:
  * by the notebooks on Databricks (source_mode = download), with root = the Unity Catalog volume;
  * by scripts/fetch_sources.py on your laptop (source_mode = volume, e.g. Databricks Free Edition, whose serverless
    compute can only reach a limited set of internet domains), with root = a local folder you then upload to the volume.

Layout under root (the volume /Volumes/<catalog>/<prefix>bronze/raw_sources):
  source_manifest.json, abs_release.json, census/, seifa/, bitre/, cer/, geo/, ocm/  core()  (00_download_sources)
  cer/sgu-*.csv                                                          cer_extra()   (03_solar_battery)
  aip_adelaide_{ulp,diesel}_latest.html, aps_latest.xlsx, aps_latest.json  fuel()      (04_fuel_economics)
  aemo/{public_prices,dispatch_is,rooftop_pv}/*.zip                      aemo()        (10_aemo_grid_ingest, volume mode)
  vehicle_offers/pages.json                                              vehicle_pages() (05_crawl_vehicle_offers)
  geo/sa4_sa.geojson                                                     sa4()         (02_story_v2)
  ato/ato_table8_*.xlsx, ato/ato_table25_*.xlsx, ato/ato_manifest.json   ato_income()  (07_income)
  policy_docs/*.pdf|*.html                                               policy_docs() (06_policy_docs)

ABS fallback: the 2021 Census and SEIFA 2021 never change, so the repo carries a South Australian extract of the four
Census tables and SEIFA Table 1 in data/snapshots/ (CC BY 4.0, see the README there). core() tries ABS first and uses
the snapshot only if ABS is down (5xx, timeout, unreachable, or a maintenance page instead of the file), or if
abs_source="snapshot". The manifest and the bronze _source column say which one was used.

Census year: census_year="latest" (default) loads the newest postal-area DataPack on the ABS DataPacks page, the SEIFA
release linked from the ABS SEIFA page (never newer than the Census) and the ASGS boundary edition matching the Census
year if ABS publishes it, else 2021. abs_release.json records what was loaded; the notebooks read their labels from it.
"""
import datetime
import io
import json
import os
import re
import socket
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
import zipfile
from html.parser import HTMLParser

USER_AGENT = "Adelaide-Green-Divide/1.0"
BROWSER_UA = "Mozilla/5.0"   # AEMO NEMWeb, AIP and CER reject unknown agents

# Domains each step needs (used by the connectivity check, 00a_check_sources).
CHECK_URLS = {
    "ABS Census and SEIFA (snapshot in the repo if down)": "https://www.abs.gov.au/",
    "ABS geography services": "https://geo.abs.gov.au/arcgis/rest/services/ASGS2021/POA/MapServer?f=json",
    "data.gov.au (BITRE vehicles, ATO income, petroleum statistics)": "https://data.gov.au/data/api/3/action/status_show",
    "Clean Energy Regulator (solar, batteries)": "https://cer.gov.au/",
    "data.sa.gov.au (suburb names)": "https://data.sa.gov.au/",
    "Open Charge Map (chargers)": "https://api.openchargemap.io/v3/referencedata/",
    "AIP (weekly fuel prices)": "https://aip.com.au/",
    "AEMO NEMWeb (live grid)": "https://nemweb.com.au/Reports/Current/",
}


def http_get(url, timeout=240, user_agent=USER_AGENT, attempts=3, headers=None):
    """GET with retries; returns (bytes, headers dict, final url)."""
    request_headers = {"User-Agent": user_agent, **(headers or {})}
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(url, headers=request_headers)
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read(), dict(response.headers), response.geturl()
        except urllib.error.HTTPError as error:
            if error.code in (401, 403, 404) or attempt == attempts - 1:
                raise
        except Exception:
            if attempt == attempts - 1:
                raise
        time.sleep(5 * 2 ** attempt)


def ckan_show(name, user_agent=USER_AGENT, rounds=8, log=print):
    """package_show on data.gov.au. Returns the dataset dict, or None if it does not exist (404). data.gov.au's API
    sometimes hangs for an hour or more, so a timeout or 5xx is retried with growing pauses (about 35 min in total)
    before giving up."""
    url = "https://data.gov.au/data/api/3/action/package_show?" + urllib.parse.urlencode({"id": name})
    for round_no in range(1, rounds + 1):
        try:
            body = http_get(url, timeout=60, user_agent=user_agent, attempts=1)[0]
            return json.loads(body).get("result")
        except urllib.error.HTTPError as error:
            if error.code in (301, 302, 303, 307, 403, 404):   # data.gov.au answers a missing dataset with a bare 302
                return None
            if error.code < 500:
                raise
            reason = f"HTTP {error.code}"
        except (OSError, ValueError) as error:   # timeouts, resets, truncated JSON
            reason = type(error).__name__
        if round_no == rounds:
            raise RuntimeError(f"data.gov.au did not answer for {name} after {rounds} tries ({reason}). The site's API "
                               "is down; re-run later.")
        pause = min(60 * round_no, 300)
        log(f"  data.gov.au not answering for {name} ({reason}); try {round_no}/{rounds}, waiting {pause}s")
        time.sleep(pause)


def ckan_newest(names, log=print):
    """data.gov.au's package_search no longer ranks these datasets reliably, so look each candidate name up directly
    (package_show), newest first, and return the first that exists."""
    for name in names:
        result = ckan_show(name, log=log)
        if result and result.get("resources"):
            return result
    raise RuntimeError("None of these data.gov.au datasets exists: " + ", ".join(names[:3]) + ", ...")


def _write(root, relative_path, content):
    if not content:
        raise RuntimeError(f"Downloaded file is empty: {relative_path}")
    destination = os.path.join(root, relative_path)
    os.makedirs(os.path.dirname(destination), exist_ok=True)
    with open(destination, "wb") as output:
        output.write(content)
    return destination


# Checks that may fail without stopping the setup job, because the repo carries a fallback.
CHECK_OPTIONAL = {"ABS Census and SEIFA (snapshot in the repo if down)"}

CENSUS_TABLES = ("G02", "G34", "G37", "G62")
# Columns 01_ingest_medallion uses from each Census table (plus POA_CODE_<year>). A newer release is checked against
# this map before anything is loaded, so a changed layout stops the run instead of loading partial data.
CENSUS_COLUMNS = {
    "G02": ["Median_tot_hhd_inc_weekly", "Average_household_size"],
    "G34": ["Num_MVs_per_dweling_0_MVs", "Num_MVs_per_dweling_1_MVs", "Num_MVs_per_dweling_2_MVs",
            "Num_MVs_per_dweling_3_MVs", "Num_MVs_per_dweling_4mo_MVs", "Num_MVs_per_dweling_Tot"],
    "G37": ["Total_DS_Flat_apart", "Total_Total", "R_Tot_Total"],
    "G62": ["One_method_Car_as_driver_P", "One_method_Tot_one_method_P"],
}
FALLBACK_YEAR = 2021   # the Census year the repo snapshot (data/snapshots) holds
DATAPACKS_PAGE = "https://www.abs.gov.au/census/find-census-data/datapacks"
SEIFA_PAGE = ("https://www.abs.gov.au/statistics/people/people-and-communities/"
              "socio-economic-indexes-areas-seifa-australia/latest-release")
SNAPSHOT_NOTE = "repo snapshot of South Australian postcodes, downloaded from ABS 2026-10-15 (data/snapshots)"


def census_url(year):
    """ABS Census GCP DataPack for postal areas, short headers."""
    return f"https://www.abs.gov.au/census/find-census-data/datapacks/download/{year}_GCP_POA_for_AUS_short-header.zip"


def seifa_url(year):
    """ABS SEIFA Postal Area indexes workbook for a release year."""
    return ("https://www.abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/"
            f"{year}/Postal%20Area%2C%20Indexes%2C%20SEIFA%20{year}.xlsx")


CENSUS_URL = census_url(FALLBACK_YEAR)
SEIFA_URL = seifa_url(FALLBACK_YEAR)


def discover_census_year(requested="latest", log=print):
    """The Census year to load: a fixed year if requested, else the newest POA GCP DataPack listed on the ABS DataPacks
    page. Falls back to the snapshot year if the page can't be read or lists none. Returns (year, how)."""
    requested = str(requested or "latest").strip().lower()
    if requested != "latest":
        return int(requested), "requested"
    try:
        page = http_get(DATAPACKS_PAGE, timeout=60, user_agent=BROWSER_UA, attempts=2)[0].decode("utf-8", "replace")
        years = sorted({int(y) for y in re.findall(r"download/(\d{4})_GCP_POA_for_AUS_short-header\.zip", page)})
    except Exception as error:
        log(f"Census discovery failed ({type(error).__name__}: {str(error)[:100]}); using {FALLBACK_YEAR}")
        return FALLBACK_YEAR, "fallback: discovery failed"
    if not years:
        log(f"No POA DataPack found on the ABS DataPacks page; using {FALLBACK_YEAR}")
        return FALLBACK_YEAR, "fallback: none listed"
    return years[-1], "ABS DataPacks page"


def discover_seifa(census_year, log=print):
    """The SEIFA release to load: the Postal Area indexes workbook linked from the ABS SEIFA latest-release page, but
    never newer than the Census year (SEIFA is built from a Census). Falls back to SEIFA for the snapshot year.
    Returns (year, url, how)."""
    try:
        page = http_get(SEIFA_PAGE, timeout=60, user_agent=BROWSER_UA, attempts=2)[0].decode("utf-8", "replace")
        links = re.findall(r'href="([^"]*Postal%20Area%2C%20Indexes%2C%20SEIFA%20(\d{4})\.xlsx)"', page)
    except Exception as error:
        log(f"SEIFA discovery failed ({type(error).__name__}: {str(error)[:100]}); using SEIFA {FALLBACK_YEAR}")
        return FALLBACK_YEAR, SEIFA_URL, "fallback: discovery failed"
    candidates = sorted((int(year), href) for href, year in links if int(year) <= int(census_year))
    if not candidates:
        log(f"No SEIFA Postal Area workbook up to {census_year} on the ABS page; using SEIFA {FALLBACK_YEAR}")
        return FALLBACK_YEAR, SEIFA_URL, "fallback: none listed"
    year, href = candidates[-1]
    return year, urllib.parse.urljoin("https://www.abs.gov.au/", href), "ABS SEIFA latest-release page"


def asgs_year_for(census_year, layer="POA", log=print):
    """The ASGS boundary edition matching the Census year if ABS publishes that layer, else the snapshot year's."""
    if int(census_year) != FALLBACK_YEAR:
        try:
            info = json.loads(http_get(f"https://geo.abs.gov.au/arcgis/rest/services/ASGS{census_year}/{layer}/MapServer?f=json",
                                       timeout=60, attempts=2)[0])
            if info.get("layers"):
                return int(census_year)
        except Exception as error:
            log(f"ASGS {census_year} {layer} not available ({type(error).__name__}); using ASGS {FALLBACK_YEAR}")
    return FALLBACK_YEAR


def _prop(properties, key):
    """Feature property by name, any case (ABS ASGS 2021 uses lower case, ASGS 2026 upper case)."""
    lowered = {k.lower(): v for k, v in properties.items()}
    return lowered.get(key.lower())


def read_abs_release(root):
    """The ABS release actually loaded (written by core()); 2021 defaults for older volumes."""
    path = os.path.join(root, "abs_release.json")
    if os.path.exists(path):
        return json.load(open(path, encoding="utf-8"))
    return {"census_year": FALLBACK_YEAR, "seifa_year": FALLBACK_YEAR, "asgs_year": FALLBACK_YEAR,
            "census_source": "unknown", "years_mismatch": False}


def check_census_layout(year, table_code, header_line):
    """Missing columns for one Census table, given its CSV header line."""
    columns = [c.strip().strip('"') for c in header_line.split(",")]
    expected = [f"POA_CODE_{year}"] + CENSUS_COLUMNS[table_code]
    return [c for c in expected if c not in columns]


def census_layout_error(year, missing):
    return RuntimeError(f"Census {year} table layout changed: {missing}; set census_year=2021 or update the column map "
                        "(CENSUS_COLUMNS in src/notebooks/sources.py and the census select in 01_ingest_medallion)")


def default_snapshot_dir():
    """data/snapshots next to src/ (works on a laptop and in the bundle's workspace files)."""
    return os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "data", "snapshots")


def _abs_is_down(error):
    """True if the error means ABS is unavailable rather than our request being wrong."""
    if isinstance(error, urllib.error.HTTPError):
        return error.code >= 500
    return isinstance(error, (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError, zipfile.BadZipFile))


# ---------------------------------------------------------------------------------------------------------------------
# Core sources (Census, SEIFA, BITRE, CER 2011+, POA points and polygons, suburb names, Open Charge Map)
# ---------------------------------------------------------------------------------------------------------------------
def core(root, ocm_api_key, volume_root=None, log=print, abs_source="auto", snapshot_dir=None, census_year="latest"):
    """Download the core sources into root and write source_manifest.json and abs_release.json. volume_root is the
    path the files will have on Databricks (defaults to root), recorded in the manifest. abs_source: "auto" (ABS, else
    the repo snapshot) or "snapshot". census_year: "latest" (the newest Census on the ABS DataPacks page) or a year."""
    volume_root = volume_root or root
    ingested_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    manifest = []

    def record(name, publisher, url, release, relative_path, content):
        _write(root, relative_path, content)
        manifest.append({"name": name, "publisher": publisher, "source_url": url, "release": release,
                         "volume_path": f"{volume_root}/{relative_path}", "bytes": len(content), "downloaded_at": ingested_at})
        log(f"  {relative_path}: {len(content):,} bytes")

    snapshot_dir = snapshot_dir or default_snapshot_dir()
    requested_year = str(census_year or "latest").strip().lower()
    release = {"census_year_requested": requested_year}

    def clear(relative_path):
        if os.path.exists(os.path.join(root, relative_path)):
            os.remove(os.path.join(root, relative_path))

    def use_snapshot(reason):
        if requested_year not in ("latest", str(FALLBACK_YEAR)):
            log(f"ABS unavailable, census_year={requested_year} requested; using the {FALLBACK_YEAR} Census snapshot "
                f"committed in the repo ({reason})")
        else:
            log(f"ABS unavailable, using the {FALLBACK_YEAR} Census snapshot committed in the repo ({reason})")
        for table_code in CENSUS_TABLES:
            path = os.path.join(snapshot_dir, f"abs_census_{FALLBACK_YEAR}", f"{FALLBACK_YEAR}Census_{table_code}_SA_POA.csv")
            record(f"ABS Census {table_code} POA", "Australian Bureau of Statistics", CENSUS_URL,
                   f"{FALLBACK_YEAR} Census; {SNAPSHOT_NOTE}", f"census/census_{table_code}_POA.csv", open(path, "rb").read())
        path = os.path.join(snapshot_dir, f"abs_seifa_{FALLBACK_YEAR}", f"seifa_poa_{FALLBACK_YEAR}_table1_sa.csv")
        record("ABS SEIFA POA indexes", "Australian Bureau of Statistics", SEIFA_URL,
               f"{FALLBACK_YEAR}; {SNAPSHOT_NOTE}", "seifa/seifa_poa_table1.csv", open(path, "rb").read())
        clear("seifa/seifa_poa.xlsx")
        release.update(census_year=FALLBACK_YEAR, seifa_year=FALLBACK_YEAR,
                       census_source=f"repo snapshot ({reason})", seifa_source="repo snapshot")

    if abs_source == "snapshot":
        use_snapshot("abs_source=snapshot")
    else:
        year, how = discover_census_year(requested_year, log=log)
        log(f"Census year: {year} ({how})")
        try:
            # ABS Census GCP DataPack for postal areas (short headers), then the matching SEIFA Postal Area indexes.
            census_zip, _, census_resolved = http_get(census_url(year))
            census_files, missing = {}, {}
            with io.BytesIO(census_zip) as temporary_zip:  # in memory: a reopened temp file fails on Windows
                with zipfile.ZipFile(temporary_zip) as archive:
                    for table_code in CENSUS_TABLES:
                        matches = [n for n in archive.namelist() if n.endswith(f"{year}Census_{table_code}_AUST_POA.csv")]
                        if len(matches) != 1:
                            missing[table_code] = f"file {year}Census_{table_code}_AUST_POA.csv ({len(matches)} found)"
                            continue
                        content = archive.read(matches[0])
                        header = content.split(b"\n", 1)[0].decode("utf-8-sig", "replace")
                        gaps = check_census_layout(year, table_code, header)
                        if gaps:
                            missing[table_code] = gaps
                        census_files[table_code] = content
            if missing:
                raise census_layout_error(year, missing)
            seifa_year, seifa_link, seifa_how = discover_seifa(year, log=log)
            log(f"SEIFA year: {seifa_year} ({seifa_how})")
            seifa_content, _, seifa_resolved = http_get(seifa_link)
            if not seifa_content.startswith(b"PK"):
                raise zipfile.BadZipFile("ABS returned a web page instead of the SEIFA workbook")
        except Exception as error:
            if not _abs_is_down(error):
                raise
            use_snapshot(f"{type(error).__name__}: {str(error)[:120]}")
        else:
            for table_code, content in census_files.items():
                record(f"ABS Census {table_code} POA", "Australian Bureau of Statistics", census_resolved,
                       f"{year} Census", f"census/census_{table_code}_POA.csv", content)
            record("ABS SEIFA POA indexes", "Australian Bureau of Statistics", seifa_resolved, str(seifa_year),
                   "seifa/seifa_poa.xlsx", seifa_content)
            clear("seifa/seifa_poa_table1.csv")
            release.update(census_year=year, seifa_year=seifa_year, census_source=f"ABS ({how})",
                           seifa_source=f"ABS ({seifa_how})")
    release["asgs_year"] = asgs_year_for(release["census_year"], "POA", log=log)
    release["years_mismatch"] = release["census_year"] != release["seifa_year"]
    if release["years_mismatch"]:
        log(f"Note: Census {release['census_year']} is joined with SEIFA {release['seifa_year']} (years_mismatch)")
    _write(root, "abs_release.json", json.dumps(release, indent=2).encode("utf-8"))

    # BITRE: the newest Road Vehicles Australia package and its registered-postcode motive-power CSV.
    this_year = datetime.date.today().year
    latest_package = ckan_newest([f"road-vehicles-australia-january-{y}" for y in range(this_year, 2022, -1)])
    bitre_resources = [
        r for r in latest_package["resources"]
        if r.get("format", "").upper() == "CSV" and "registered postcode" in r.get("name", "").lower()
        and "motive power" in r.get("name", "").lower() and "make and model" not in r.get("name", "").lower()
    ]
    if len(bitre_resources) != 1:
        raise RuntimeError(f"Expected one BITRE postcode/motive-power resource, found {len(bitre_resources)}")
    bitre_content, _, bitre_resolved = http_get(bitre_resources[0]["url"])
    record(bitre_resources[0]["name"], "Bureau of Infrastructure and Transport Research Economics", bitre_resolved,
           latest_package["title"], "bitre/rva_latest_poa_motive.csv", bitre_content)

    # CER SGU solar installations and capacity, monthly from 2011 to present.
    cer_files = {
        "cer/sgu_solar_installations_2011_present.csv": (
            "https://cer.gov.au/document/sgu-solar-installations-2011-to-present-and-totals", "SGU solar installations 2011 to present"),
        "cer/sgu_solar_capacity_2011_present.csv": (
            "https://cer.gov.au/document/sgu-solar-capacity-2011-to-present-and-totals", "SGU solar capacity 2011 to present"),
    }
    for relative_path, (url, name) in cer_files.items():
        content, headers, resolved_url = http_get(url)
        record(name, "Clean Energy Regulator", resolved_url, headers.get("Last-Modified", "current release"), relative_path, content)

    # ABS ASGS POA representative points (layer 2) and generalized polygons (layer 1), for the edition matching the
    # Census year. Properties also get year-free keys (poa_code, poa_name) so the notebooks don't depend on the edition.
    asgs = release["asgs_year"]
    for layer, name, relative_path in ((2, "ABS ASGS POA representative points", "geo/poa_points_sa.geojson"),
                                       (1, "ABS ASGS generalized POA polygons", "geo/poa_boundaries_sa.geojson")):
        url = (f"https://geo.abs.gov.au/arcgis/rest/services/ASGS{asgs}/POA/MapServer/{layer}/query?"
               + urllib.parse.urlencode({"where": f"poa_code_{asgs} LIKE '5%'", "outFields": f"poa_code_{asgs},poa_name_{asgs}",
                                         "returnGeometry": "true", "outSR": "4326", "f": "geojson"}))
        content, _, resolved = http_get(url)
        payload = json.loads(content)
        if not payload.get("features"):
            raise RuntimeError(f"ABS POA feature service returned no South Australian features (ASGS {asgs}, layer {layer})")
        for feature in payload["features"]:
            properties = feature["properties"]
            properties["poa_code"] = _prop(properties, f"poa_code_{asgs}")
            properties["poa_name"] = _prop(properties, f"poa_name_{asgs}")
        record(name, "Australian Bureau of Statistics", resolved, f"ASGS {asgs}", relative_path,
               json.dumps(payload).encode("utf-8"))

    # Official South Australian suburb names by postcode.
    suburbs_url = ("https://data.sa.gov.au/data/dataset/e4d3a355-29d7-4bdc-a81d-13fd5ed09ef9/"
                   "resource/58b3b8ef-f292-4e27-a7bc-215ad7670cda/download/suburbs.csv")
    suburbs_content, suburbs_headers, suburbs_resolved = http_get(suburbs_url)
    record("South Australian suburbs and postcodes", "Government of South Australia", suburbs_resolved,
           suburbs_headers.get("Last-Modified", "current release"), "geo/sa_suburbs.csv", suburbs_content)

    # Open Charge Map (needs a free API key).
    ocm_url = "https://api.openchargemap.io/v3/poi?" + urllib.parse.urlencode({
        "countrycode": "AU", "latitude": -30.0, "longitude": 135.0, "distance": 1000, "distanceunit": "KM",
        "maxresults": 10000, "compact": "true", "verbose": "false", "key": ocm_api_key})
    ocm_content = http_get(ocm_url)[0]
    if not json.loads(ocm_content):
        raise RuntimeError("Open Charge Map returned no records")
    record("Open Charge Map South Australia POIs", "Open Charge Map", "https://api.openchargemap.io/v3/poi",
           ingested_at[:10], "ocm/chargers_sa.json", ocm_content)

    _write(root, "source_manifest.json", json.dumps(manifest, indent=2).encode("utf-8"))
    return manifest


def check_manifest(root):
    """Volume mode: confirm the uploaded core files are all there. Returns the manifest."""
    path = os.path.join(root, "source_manifest.json")
    if not os.path.exists(path):
        raise RuntimeError(f"{path} not found. Run scripts/fetch_sources.py on your laptop and upload the folder (see README).")
    manifest = json.load(open(path, encoding="utf-8"))
    missing = [m["volume_path"] for m in manifest if not os.path.exists(m["volume_path"])]
    if missing:
        raise RuntimeError(f"Uploaded sources are incomplete; missing: {missing}. Re-run scripts/fetch_sources.py and upload.")
    return manifest


# ---------------------------------------------------------------------------------------------------------------------
# CER 2001-2010 solar, batteries and battery capacity (03_solar_battery)
# ---------------------------------------------------------------------------------------------------------------------
CER_EXTRA = {
    "solar_installs_2001_2010": "sgu-solar-installations-2001-to-2010",
    "battery_installs": "sgu-battery-installations-2011-to-present-and-totals",
    "battery_kwh": "sgu-battery-capacity-2011-to-present-and-totals",
}


def cer_extra(root, log=print):
    """Writes cer/<slug>.csv for each CER_EXTRA file; returns {key: text}."""
    raw = {}
    for key, slug in CER_EXTRA.items():
        content = http_get("https://cer.gov.au/document/" + slug, timeout=180, user_agent=BROWSER_UA)[0]
        if not content.startswith(b"Small"):
            raise RuntimeError(f"Unexpected content for {slug}: {content[:120]!r}")
        _write(root, f"cer/{slug}.csv", content)
        raw[key] = content.decode("utf-8-sig")
        log(f"  cer/{slug}.csv: {len(content):,} bytes")
    return raw


# ---------------------------------------------------------------------------------------------------------------------
# AIP weekly Adelaide pump prices and DCCEEW Australian Petroleum Statistics (04_fuel_economics)
# ---------------------------------------------------------------------------------------------------------------------
AIP = {
    "ULP": "https://aip.com.au/pricing/petrol/south-australian-retail-petrol-prices/adelaide/",
    "Diesel": "https://aip.com.au/pricing/diesel/south-australian-retail-diesel-prices/adelaide/",
}


def fuel(root, log=print):
    """Writes aip_adelaide_<fuel>_latest.html, aps_latest.xlsx and aps_latest.json (name + url of the extract)."""
    for fuel_name, url in AIP.items():
        html = http_get(url, timeout=180, user_agent=BROWSER_UA)[0]
        _write(root, f"aip_adelaide_{fuel_name.lower()}_latest.html", html)
        log(f"  aip_adelaide_{fuel_name.lower()}_latest.html: {len(html):,} bytes")
    # energy.gov.au blocks cloud IP ranges, so use DCCEEW's official mirror on data.gov.au (CKAN API): newest extract.
    pkg = ckan_show("australian-petroleum-statistics", user_agent=BROWSER_UA, log=log)
    if not pkg:
        raise RuntimeError("data.gov.au has no dataset australian-petroleum-statistics")
    xlsx = [r for r in pkg["resources"] if r.get("url", "").lower().endswith(".xlsx")]
    latest = max(xlsx, key=lambda r: r.get("last_modified") or r.get("created") or "")
    aps = http_get(latest["url"], timeout=180, user_agent=BROWSER_UA)[0]
    _write(root, "aps_latest.xlsx", aps)
    _write(root, "aps_latest.json", json.dumps({"name": latest.get("name", ""), "url": latest["url"]}).encode("utf-8"))
    log(f"  aps_latest.xlsx: {len(aps):,} bytes ({latest.get('name', '')})")


# ---------------------------------------------------------------------------------------------------------------------
# AEMO NEMWeb (laptop download for volume mode; the notebook downloads incrementally itself in download mode)
# ---------------------------------------------------------------------------------------------------------------------
AEMO_BASE = "https://nemweb.com.au/Reports/Current"
AEMO_FEEDS = {
    "public_prices": f"{AEMO_BASE}/Public_Prices/",
    "dispatch_is": f"{AEMO_BASE}/DispatchIS_Reports/",
    "rooftop_pv": f"{AEMO_BASE}/ROOFTOP_PV/ACTUAL/",
}


def aemo_list(url):
    html = http_get(url, timeout=120, user_agent=BROWSER_UA, attempts=4)[0].decode("utf-8", "ignore")
    return sorted(set(re.findall(r"([A-Z0-9_]+\.zip)", html, flags=re.I)))


def aemo(root, days=30, log=print):
    """Daily price files for the last `days` days, rooftop PV for the same period, and today's 5-minute dispatch files."""
    since = (datetime.date.today() - datetime.timedelta(days=days)).strftime("%Y%m%d")
    wanted = {
        "public_prices": [n for n in aemo_list(AEMO_FEEDS["public_prices"]) if n[14:22] >= since],
        "rooftop_pv": [n for n in aemo_list(AEMO_FEEDS["rooftop_pv"])
                       if "ROOFTOP_PV_ACTUAL_MEASUREMENT" in n.upper() and re.search(r"_(\d{8})", n) and re.search(r"_(\d{8})", n).group(1) >= since],
    }
    newest_day = max(wanted["public_prices"], default="")[14:22]
    wanted["dispatch_is"] = [n for n in aemo_list(AEMO_FEEDS["dispatch_is"]) if n[18:26] > newest_day]
    for feed, names in wanted.items():
        folder = os.path.join(root, "aemo", feed)
        os.makedirs(folder, exist_ok=True)
        have = set(os.listdir(folder))
        for name in names:
            if name not in have:
                _write(root, f"aemo/{feed}/{name}", http_get(AEMO_FEEDS[feed] + name, timeout=120, user_agent=BROWSER_UA, attempts=4)[0])
                time.sleep(0.3)
        log(f"  aemo/{feed}: {len(names)} files")


# ---------------------------------------------------------------------------------------------------------------------
# Car brand pages (05_crawl_vehicle_offers): polite fetch, robots.txt respected, one level of offer/price links
# ---------------------------------------------------------------------------------------------------------------------
CRAWLER_UA = "AdelaideGreenDivideBot/1.0 (open-source weekly new-car price check on Databricks)"
DELAY_S, CRAWL_TIMEOUT_S, MAX_LINKS = 2.0, 30, 10
PRICE_RE = re.compile(r"\$\s?\d{1,3}(?:,\d{3})+")
LINK_RE = re.compile(r"offer|special|deals?(?![a-z])|drive-?away|price-?list|pricing", re.I)


class PageText(HTMLParser):
    """Visible text plus JSON-LD (where many sites put prices); collects links."""
    def __init__(self):
        super().__init__()
        self.parts, self.links, self.skip, self.json_ld = [], [], 0, False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in ("script", "style", "noscript", "svg"):
            self.skip += 1
            self.json_ld = tag == "script" and attrs.get("type") == "application/ld+json"
        if tag == "a" and attrs.get("href"):
            self.links.append(attrs["href"])

    def handle_endtag(self, tag):
        if tag in ("script", "style", "noscript", "svg") and self.skip:
            self.skip -= 1
            self.json_ld = False

    def handle_data(self, data):
        if not self.skip or self.json_ld:
            self.parts.append(data)


class Crawler:
    def __init__(self):
        self.robots, self.last_hit = {}, {}

    def _get(self, url):
        host = urllib.parse.urlparse(url).netloc
        wait = DELAY_S - (time.time() - self.last_hit.get(host, 0))
        if wait > 0:
            time.sleep(wait)
        self.last_hit[host] = time.time()
        request = urllib.request.Request(url, headers={"User-Agent": CRAWLER_UA, "Accept": "text/html,application/xhtml+xml"})
        try:
            with urllib.request.urlopen(request, timeout=CRAWL_TIMEOUT_S) as response:
                return response.status, response.read().decode("utf-8", "ignore")
        except urllib.error.HTTPError as error:
            return error.code, ""

    def allowed(self, url):
        p = urllib.parse.urlparse(url)
        host = f"{p.scheme}://{p.netloc}"
        if host not in self.robots:
            try:
                status, text = self._get(f"{host}/robots.txt")
                if status in (401, 403):
                    self.robots[host] = None            # robots.txt itself refused: treat as disallow all (standard)
                elif status >= 400:
                    self.robots[host] = "allow"         # no robots.txt
                else:
                    rp = urllib.robotparser.RobotFileParser()
                    rp.parse(text.splitlines())
                    self.robots[host] = rp
            except Exception:
                self.robots[host] = "allow"
        rule = self.robots[host]
        return rule == "allow" or (rule is not None and rule.can_fetch(CRAWLER_UA, url))

    def fetch(self, url):
        if not self.allowed(url):
            return {"fetch_status": "blocked_robots", "http_status": None, "text": "", "links": []}
        try:
            status, html = self._get(url)
        except Exception as error:
            return {"fetch_status": "error", "http_status": None, "text": "", "links": [], "error": type(error).__name__}
        if status in (401, 403, 429):
            return {"fetch_status": "blocked_http", "http_status": status, "text": "", "links": []}
        if status >= 400:
            return {"fetch_status": "http_error", "http_status": status, "text": "", "links": []}
        parser = PageText()
        parser.feed(html)
        text = re.sub(r"\s+", " ", " ".join(parser.parts)).strip()
        return {"fetch_status": "readable" if PRICE_RE.search(text) else "js_no_prices", "http_status": status,
                "text": text, "links": parser.links}


def offer_links(base_url, links):
    base = urllib.parse.urlparse(base_url)
    out = []
    for href in links:
        u = urllib.parse.urljoin(base_url, href.split("#")[0])
        p = urllib.parse.urlparse(u)
        if p.scheme.startswith("http") and p.netloc == base.netloc and u.rstrip("/") != base_url.rstrip("/") \
                and LINK_RE.search(p.path) and u not in out:
            out.append(u)
    return out[:MAX_LINKS]


def vehicle_pages(sources, include_disabled=False, log=print):
    """sources: dicts with brand, url, page_type, enabled, notes. Returns one dict per page (text included)."""
    crawler, pages = Crawler(), []
    for src in sources:
        meta = {"brand": src["brand"], "page_type": src["page_type"], "source_url": src["url"]}
        if not src["enabled"] and not include_disabled:
            pages.append({**meta, "page_url": src["url"], "fetch_status": "skipped_disabled", "http_status": None,
                          "text": "", "note": src.get("notes", "")})
            continue
        first = crawler.fetch(src["url"])
        pages.append({**meta, "page_url": src["url"], **first})
        if first["fetch_status"] in ("readable", "js_no_prices"):
            for link in offer_links(src["url"], first["links"]):
                pages.append({**meta, "page_url": link, **crawler.fetch(link)})
    for p in pages:
        p.pop("links", None)
        log(f"  {p['fetch_status']:17} {str(p.get('http_status')):5} {len(p.get('text', '')):7,} chars  {p['page_url']}")
    return pages


def save_vehicle_pages(root, pages):
    crawled_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    _write(root, "vehicle_offers/pages.json", json.dumps({"crawled_at": crawled_at, "pages": pages}).encode("utf-8"))


def load_vehicle_pages(root):
    path = os.path.join(root, "vehicle_offers", "pages.json")
    if not os.path.exists(path):
        raise RuntimeError(f"{path} not found. Run scripts/fetch_sources.py and upload the folder (see README).")
    data = json.load(open(path, encoding="utf-8"))
    return data["crawled_at"], data["pages"]


# ---------------------------------------------------------------------------------------------------------------------
# ABS SA4 regions (02_story_v2)
# ---------------------------------------------------------------------------------------------------------------------
def sa4_url(year):
    """ABS SA4 regions for South Australia (state code 4, excluding the 'Migratory' and 'No usual address' codes)."""
    return (f"https://geo.abs.gov.au/arcgis/rest/services/ASGS{year}/SA4/MapServer/0/query?"
            + urllib.parse.urlencode({"where": f"state_code_{year}='4' AND sa4_code_{year} < '490'",
                                      "outFields": f"sa4_code_{year},sa4_name_{year}", "returnGeometry": "true",
                                      "outSR": "4326", "maxAllowableOffset": "0.0005", "f": "geojson"}))


SA4_URL = sa4_url(FALLBACK_YEAR)


def sa4(root, log=print):
    """SA4 regions for the ASGS edition core() used (abs_release.json); year-free keys sa4_code, sa4_name added."""
    year = read_abs_release(root).get("asgs_year", FALLBACK_YEAR)
    if year != FALLBACK_YEAR and asgs_year_for(year, "SA4", log=log) != year:
        year = FALLBACK_YEAR
    url = sa4_url(year)
    payload = json.loads(http_get(url, timeout=120)[0])
    if len(payload.get("features", [])) < 4:
        raise RuntimeError(f"ABS SA4 service returned fewer than 4 regions (ASGS {year})")
    for feature in payload["features"]:
        feature["properties"]["sa4_code"] = _prop(feature["properties"], f"sa4_code_{year}")
        feature["properties"]["sa4_name"] = _prop(feature["properties"], f"sa4_name_{year}")
    payload["asgs_year"], payload["source_url"] = year, url
    content = json.dumps(payload).encode("utf-8")
    _write(root, "geo/sa4_sa.geojson", content)
    log(f"  geo/sa4_sa.geojson: {len(content):,} bytes (ASGS {year})")


# ---------------------------------------------------------------------------------------------------------------------
# ATO Taxation Statistics: taxable income by postcode, newest income year on data.gov.au (07_income)
#   Table 8:  median and average taxable income by postcode, 2003-04 and 2013-14 to the latest year
#   Table 25: selected items by postcode (salary, rent, business income, deductions, super), latest year
# Licence: Creative Commons Attribution 2.5 Australia (stated on the data.gov.au dataset page).
# ---------------------------------------------------------------------------------------------------------------------
ATO_TABLES = {"Individuals - Table 8": "ato/ato_table8_median_average_by_postcode.xlsx",
              "Individuals - Table 25": "ato/ato_table25_selected_items_by_postcode.xlsx"}


def ato_income(root, log=print):
    """Find the newest 'Taxation Statistics YYYY-YY' dataset on data.gov.au, download Tables 8 and 25 and write
    ato/ato_manifest.json (dataset, income year, licence, file URLs)."""
    this_year = datetime.date.today().year
    package = ckan_newest([f"taxation-statistics-{y}-{(y + 1) % 100:02d}" for y in range(this_year, 2018, -1)])
    income_year = package["name"].removeprefix("taxation-statistics-")
    files = []
    for resource_name, relative_path in ATO_TABLES.items():
        matches = [r for r in package["resources"] if r.get("name", "").strip() == resource_name]
        if len(matches) != 1:
            raise RuntimeError(f"Expected one '{resource_name}' in {package['name']}, found {len(matches)}")
        content, _, resolved = http_get(matches[0]["url"])
        _write(root, relative_path, content)
        files.append({"table": resource_name, "path": relative_path, "source_url": resolved, "bytes": len(content)})
        log(f"  {relative_path}: {len(content):,} bytes")
    manifest = {"dataset": package["title"], "dataset_url": f"https://data.gov.au/data/dataset/{package['name']}",
                "income_year": income_year, "publisher": "Australian Taxation Office",
                "licence": package.get("license_title"), "licence_url": package.get("license_url"),
                "downloaded_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), "files": files}
    _write(root, "ato/ato_manifest.json", json.dumps(manifest, indent=2).encode("utf-8"))
    return manifest


# ---------------------------------------------------------------------------------------------------------------------
# Official EV and solar policy documents (06_policy_docs, Decision Room). Saved as published (PDF or web page).
# Not redistributed in the repo; downloaded from the publisher. See policy_docs/INDEX.md.
# ---------------------------------------------------------------------------------------------------------------------
POLICY_DOCS = {
    "2023_National_Electric_Vehicle_Strategy_DCCEEW":
        "https://www.dcceew.gov.au/sites/default/files/documents/national-electric-vehicle-strategy.pdf",
    "2026_Electric_Car_Discount_Review_Final_Report_Treasury":
        "https://treasury.gov.au/sites/default/files/2026-06/p2026-766052-final-report-edc-review.pdf",
    "2026_Cheaper_Home_Batteries_Program_DCCEEW":
        "https://www.dcceew.gov.au/energy/programs/cheaper-home-batteries",
    "2026_Cheaper_Home_Batteries_Eligibility_DCCEEW":
        "https://www.dcceew.gov.au/energy/programs/cheaper-home-batteries/eligibility-information",
    "2026_Solar_Sharer_Offer_Fact_Sheet_AER":
        "https://www.aer.gov.au/system/files/2026-05/AER%20-%20Solar%20Sharer%20Offer%20fact%20sheet%20-%20DMO%208%20final%20determination.pdf",
    "2026_Default_Market_Offer_2026-27_Final_Determination_AER":
        "https://www.aer.gov.au/system/files/2026-05/AER%20-%20Final%20determination%20-%20Default%20market%20offer%202026%E2%80%9327.pdf",
    "2025_EV_Charger_for_Strata_Residents_energy_gov_au":
        "https://www.energy.gov.au/electric-vehicles/owning-electric-vehicle/charging-options-houses-and-strata/installing-personal-ev-charger-strata-building-residents",
    "2026_SA_Electric_Vehicles_Policy_FAQ_DEM":
        "https://energymining.sa.gov.au/industry/hydrogen-and-renewable-energy/electric-vehicles",
    "2026_SA_Statewide_EV_Charging_Network_DEM":
        "https://energymining.sa.gov.au/industry/hydrogen-and-renewable-energy/electric-vehicles/statewide-EV-charging-network",
}


def policy_docs(root, log=print):
    """Download each document that isn't already there (a PDF you saved yourself, same name, is kept).
    Returns {name: status}. Failures are reported, not raised: some government sites block automated downloads."""
    folder = os.path.join(root, "policy_docs")
    os.makedirs(folder, exist_ok=True)
    have = {os.path.splitext(n)[0] for n in os.listdir(folder)}
    status = {}
    for name, url in POLICY_DOCS.items():
        if name in have:
            status[name] = "already present"
            continue
        try:
            content, headers, _ = http_get(url, timeout=120, user_agent=BROWSER_UA, attempts=2)
            ext = ".pdf" if content[:4] == b"%PDF" else ".html"
            _write(root, f"policy_docs/{name}{ext}", content)
            status[name] = f"downloaded ({ext[1:]}, {len(content):,} bytes)"
        except Exception as error:
            status[name] = f"not downloaded: {type(error).__name__} {str(error)[:80]}"
        log(f"  {name}: {status[name]}")
    return status

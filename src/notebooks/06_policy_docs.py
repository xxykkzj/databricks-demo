# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide: policy documents for the Decision Room
# MAGIC Reads the official policy documents (PDFs and web pages, downloaded from the publishers by `sources.policy_docs`) from
# MAGIC `raw_sources/policy_docs` in the bronze volume, stores the text of every page in
# MAGIC `gold.policy_doc_pages`, and checks each vetted quote word for word against that text. Only quotes found in a PDF
# MAGIC are written to `gold.policy_facts`, with the page they were found on. The Decision Room's policy agent quotes only
# MAGIC from `gold.policy_facts`, so every quote and page it shows can be traced to the document.
# MAGIC
# MAGIC Some government sites block automated downloads. Any document that can't be fetched is skipped (its quotes are left
# MAGIC out and listed below); to include it, save the page as PDF in your browser with the same file name and upload it to
# MAGIC that folder (see `policy_docs/INDEX.md`).

# COMMAND ----------
# MAGIC %pip install pypdf==5.1.0 --quiet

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
try:
    dbutils.widgets.dropdown("source_mode", "download", ["download", "volume"])
    SOURCE_MODE = dbutils.widgets.get("source_mode")
except Exception:
    SOURCE_MODE = "download"
RAW = f"/Volumes/{CATALOG}/{BRONZE}/raw_sources"
VOLUME = f"{RAW}/policy_docs"

# COMMAND ----------
import os
import re

import pypdf
from sources import PageText, policy_docs

if SOURCE_MODE == "download":
    policy_docs(RAW)
os.makedirs(VOLUME, exist_ok=True)

rows = []
for name in sorted(os.listdir(VOLUME)):
    stem, ext = os.path.splitext(name)
    path = os.path.join(VOLUME, name)
    if ext.lower() == ".pdf":
        for i, page in enumerate(pypdf.PdfReader(path).pages):
            rows.append((stem, i + 1, re.sub(r"\s+", " ", page.extract_text() or "").strip()))
    elif ext.lower() in (".html", ".htm"):
        parser = PageText()      # a web page is one "page"
        parser.feed(open(path, encoding="utf-8", errors="ignore").read())
        rows.append((stem, 1, re.sub(r"\s+", " ", " ".join(parser.parts)).strip()))
if not rows:
    raise RuntimeError(f"No policy documents in {VOLUME}. See policy_docs/INDEX.md.")
(spark.createDataFrame(rows, "doc string, page int, text string")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.policy_doc_pages"))
spark.sql(f"COMMENT ON TABLE {G}.policy_doc_pages IS 'Text of every page of the official EV and solar policy documents in raw_sources/policy_docs (PDF page numbers; a web page is page 1).'")
print(len(rows), "pages from", len({r[0] for r in rows}), "documents")

# COMMAND ----------
# MAGIC %md ## Vetted facts
# MAGIC Each fact is a short verbatim quote from an official document. `topics` says which questions it helps with;
# MAGIC `counterpoint` marks the document's own balancing points, which the agent must include.

# COMMAND ----------
TITLES = {
    "2023_National_Electric_Vehicle_Strategy_DCCEEW": "National Electric Vehicle Strategy (DCCEEW, 2023)",
    "2026_Electric_Car_Discount_Review_Final_Report_Treasury": "Electric Car Discount review, final report (Treasury, 2026)",
    "2026_Cheaper_Home_Batteries_Program_DCCEEW": "Cheaper Home Batteries Program (DCCEEW)",
    "2026_Cheaper_Home_Batteries_Eligibility_DCCEEW": "Cheaper Home Batteries Program eligibility (DCCEEW)",
    "2026_Solar_Sharer_Offer_Fact_Sheet_AER": "Solar Sharer Offer fact sheet (AER, 2026)",
    "2025_EV_Charger_for_Strata_Residents_energy_gov_au": "Installing an EV charger for strata residents (energy.gov.au, 2025)",
    "2026_SA_Electric_Vehicles_Policy_FAQ_DEM": "Electric vehicles FAQ (SA Department for Energy and Mining)",
    "2026_SA_Statewide_EV_Charging_Network_DEM": "Statewide EV charging network (SA Department for Energy and Mining)",
}
# (id, doc, quote, topics, counterpoint)
FACTS = [
    ("nevs_renters", "2023_National_Electric_Vehicle_Strategy_DCCEEW",
     "charging options for renters and people living in apartment buildings", "home_charging,renters,charging", False),
    ("nevs_poorest", "2023_National_Electric_Vehicle_Strategy_DCCEEW",
     "the poorest in society tend to be exposed to higher levels of pollution than people with higher incomes", "equity", False),
    ("ecd_vertical", "2026_Electric_Car_Discount_Review_Final_Report_Treasury",
     "the ECD provides greater benefits for car buyers on higher incomes who pay a higher marginal tax rate", "upfront_cost,ev_discount,equity", False),
    ("ecd_horizontal", "2026_Electric_Car_Discount_Review_Final_Report_Treasury",
     "only available to private EV buyers who can access salary packaging arrangements", "upfront_cost,ev_discount,equity", False),
    ("ecd_cost", "2026_Electric_Car_Discount_Review_Final_Report_Treasury",
     "The annual tax expenditure is forecast to be $1.35 billion in 2025–26 and is expected to grow to $2.8 billion in 2028–29", "ev_discount,policy_cost", False),
    ("ecd_counter", "2026_Electric_Car_Discount_Review_Final_Report_Treasury",
     "other submissions argued that EV uptake in outer suburban areas indicated that it was not confined to high-income earners", "upfront_cost,ev_discount,equity", True),
    ("chbp_discount", "2026_Cheaper_Home_Batteries_Program_DCCEEW",
     "a discount of around 30% on the upfront cost of installing a range of small-scale battery systems (5 kWh to 100 kWh)", "battery,upfront_cost", False),
    ("sharer_nopanels", "2026_Solar_Sharer_Offer_Fact_Sheet_AER",
     "to enable households to benefit from Australia’s abundant solar generation regardless of whether they have solar panels", "solar,renters,charging", False),
    ("sharer_caveat", "2026_Solar_Sharer_Offer_Fact_Sheet_AER",
     "may not experience lower bills from transferring to the Solar Sharer Offer even if they change their behaviour", "solar,charging", True),
    ("strata_tenant", "2025_EV_Charger_for_Strata_Residents_energy_gov_au",
     "If you are a tenant, you must seek your landlord’s approval to proceed", "home_charging,renters,charging", False),
    ("sa_subsidy_end", "2026_SA_Electric_Vehicles_Policy_FAQ_DEM",
     "EV purchase subsidies (external site) for new battery electric or hydrogen cell fuel vehicles in South Australia ended on 1 January 2024", "upfront_cost,ev_discount", False),
    ("sa_strata", "2026_SA_Electric_Vehicles_Policy_FAQ_DEM",
     "formal approval from the Owners Corporation or Strata Corporation is required for installing EV chargers in apartments or strata complexes", "home_charging,renters", False),
    ("sa_network", "2026_SA_Statewide_EV_Charging_Network_DEM",
     "awarded a grant of $12.35 million to the Royal Automobile Association of Australia (RAA) to construct and operate Australia's first statewide electric vehicle (EV) charging network", "charger_access,charging", False),
]


def norm(s):
    return re.sub(r"\s+", " ", s.replace("’", "'").replace("‘", "'")).lower()


pages = spark.table(f"{G}.policy_doc_pages").collect()
facts, missing = [], []
for fid, doc, quote, topics, counter in FACTS:
    hits = [p.page for p in pages if p.doc == doc and norm(quote) in norm(p.text)]
    if hits:
        facts.append((fid, doc, TITLES[doc], quote, min(hits), topics, counter))
    else:
        missing.append(fid)
docs_present = {p.doc for p in pages}
skipped = [fid for fid, doc, *_ in FACTS if doc not in docs_present]
not_found = [fid for fid in missing if fid not in skipped]
if skipped:
    print(f"Skipped (document not downloaded): {skipped}")
if not_found:
    print(f"WARNING: quotes not found word for word in their document (left out): {not_found}")
if not facts:
    raise RuntimeError("No vetted policy quotes could be verified against the documents.")
(spark.createDataFrame(facts, "fact_id string, doc string, title string, quote string, page int, topics string, counterpoint boolean")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.policy_facts"))
spark.sql(f"COMMENT ON TABLE {G}.policy_facts IS 'Vetted quotes from official EV and solar policy documents, each checked word for word against the document text in policy_doc_pages; page = PDF page where found. counterpoint = the document''s own balancing point.'")
display(spark.table(f"{G}.policy_facts"))

# COMMAND ----------
# MAGIC %md ## Reference: Adelaide installed solar prices
# MAGIC Solar Choice Price Index, 1 October 2026: average fully installed residential solar system prices for Adelaide,
# MAGIC including GST and the STC discount. A dated snapshot: check the source before quoting it as current. Battery installed
# MAGIC prices are not included (no verified Adelaide source), so the Decision Room says battery cost isn't in the data.

# COMMAND ----------
SOLAR_URL = "https://www.solarchoice.net.au/solar-panels/solar-power-system-prices/"
solar_prices = [(3, 3610), (4, 4060), (5, 4740), (6, 5320), (7, 6140), (10, 8360)]
(spark.createDataFrame([("Adelaide", float(kw), float(aud), round(aud / kw), "2026-10-01", "Solar Choice Price Index",
                         "Average fully installed price, includes GST and the STC discount", SOLAR_URL)
                        for kw, aud in solar_prices],
                       "city string, system_kw double, installed_price_aud double, price_per_kw_aud long, index_date string, "
                       "source string, basis string, source_url string")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{G}.ref_solar_installed_cost"))
spark.sql(f"COMMENT ON TABLE {G}.ref_solar_installed_cost IS 'Adelaide average fully installed residential solar prices by system size (Solar Choice Price Index, 1 Oct 2026; incl. GST and STC discount). Dated snapshot. No payback is computed: savings depend on household usage and tariff, which are not in the data.'")
display(spark.table(f"{G}.ref_solar_installed_cost"))

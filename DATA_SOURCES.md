# Data sources and reuse terms

Everything is downloaded from the publisher at run time. The only data in this repo is a South Australian extract of
the 2021 Census tables and SEIFA 2021 Table 1 in [data/snapshots](data/snapshots/README.md) (ABS, CC BY 4.0), used
only if ABS is down. Terms were checked on
1–2 November 2026. Where we couldn't confirm the terms, the table says "check terms". Read each publisher's terms
before you republish anything derived from them.

| Data | Publisher | URL used | Licence / reuse terms | Attribution |
|---|---|---|---|---|
| 2021 Census DataPack (G02, G34, G37, G62) by postal area | Australian Bureau of Statistics | abs.gov.au/census/find-census-data/datapacks | CC BY 4.0 (ABS website copyright notice; excludes logos, Census branding, microdata) | "Source: Australian Bureau of Statistics, 2021 Census" |
| SEIFA 2021, postal area indexes | Australian Bureau of Statistics | abs.gov.au/statistics/people/people-and-communities/socio-economic-indexes-areas-seifa-australia/2021 | CC BY 4.0 | "Source: ABS, SEIFA 2021" |
| ASGS 2021 postal area points and polygons, SA4 regions | Australian Bureau of Statistics | geo.abs.gov.au/arcgis/rest/services/ASGS2021 | CC BY 4.0 | "Source: ABS, ASGS Edition 3" |
| Motor vehicles by registered postcode and motive power | Bureau of Infrastructure and Transport Research Economics (via data.gov.au) | data.gov.au, "Road Vehicles Australia, January 2026" | CC BY 3.0 AU per the data.gov.au catalogue for 2023/2025/2026 releases (Jan 2024 listed as CC BY 2.5 AU): check the release you use | "Source: BITRE, Road Vehicles Australia" |
| Taxable income by postcode (Individuals Tables 8 and 25), newest income year (2023-24 at time of writing) | Australian Taxation Office (via data.gov.au) | data.gov.au, dataset "Taxation Statistics 2023-24" (the pipeline picks the newest "Taxation Statistics YYYY-YY") | CC BY 2.5 AU (stated on the data.gov.au dataset page) | "Source: Australian Taxation Office, Taxation Statistics 2023-24" |
| Small-scale solar and battery installations by postcode | Clean Energy Regulator | cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data | CC BY 4.0 (CER copyright policy). CER asks that you don't republish copies of its web pages or imply endorsement | "Based on Clean Energy Regulator material licensed under a Creative Commons Attribution 4.0 licence" |
| South Australian suburbs and postcodes | Government of South Australia (data.sa.gov.au) | data.sa.gov.au, dataset e4d3a355-… | Check terms (data.sa.gov.au datasets are usually CC BY 4.0; see the dataset page) | "Source: Government of South Australia" |
| EV chargers | Open Charge Map | api.openchargemap.io/v3/poi (free API key) | OCM contributor data is CC BY 4.0 (since April 2022). Imported records keep their provider's licence: check each record's DataProvider. The API has usage rules (identify your app, don't hammer it) and no SLA | "Charging locations: Open Charge Map contributors, CC BY 4.0" (plus provider credits shown to end users) |
| Weekly Adelaide petrol and diesel prices | Australian Institute of Petroleum (MotorMouth data) | aip.com.au/pricing | **Check terms.** We found no general reuse licence; AIP's pages credit MotorMouth and other suppliers. Ask petrolprices@aip.com.au before republishing | "Source: AIP, MotorMouth data" |
| Australian Petroleum Statistics (sales by state, import cover) | DCCEEW (via data.gov.au) | data.gov.au, package "australian-petroleum-statistics" | CC BY 4.0 | "Australian Petroleum Statistics, Commonwealth of Australia [year]" |
| SA grid prices, demand, rooftop PV (5- and 30-minute) | Australian Energy Market Operator | nemweb.com.au/Reports/Current | AEMO Copyright Permissions: public AEMO material may be used for any purpose if you identify it accurately and credit AEMO | "Source: AEMO NEMWeb" |
| New-car prices | Car brands and dealers listed in `data/vehicle_sources.csv` | each page in that file | **Check terms.** Prices are facts, but each site has its own terms of use. The crawler identifies itself, obeys robots.txt, waits 2 s between requests and reads at most 10 linked pages per source. Disabled rows say why | Quote the page and the date checked (`price_basis`) |
| List prices and energy use (`data/vehicle_models.csv`) | CarExpert, carsales, CarsGuide, Green Vehicle Guide, NSW VESR, manufacturers | URLs in the CSV | Facts with their source URL. The Green Vehicle Guide has no bulk download, so energy use is a curated seed file with a source per row | Source URL per row |
| Tariffs, stamp duty, rego, emission factors (in `04_fuel_economics`) | AER, RAA, RevenueSA, SA Government Gazette, CTP Regulator, DCCEEW National Greenhouse Accounts, ABS SMVU | URLs in `bronze.ref_assumptions` and `bronze.ref_charging_tariffs` | Government material is generally CC BY 4.0. Check RAA terms | Source URL per row |
| Installed solar prices (`06_policy_docs`) | Solar Choice Price Index, 1 Oct 2026 | solarchoice.net.au | **Check terms.** Dated snapshot of published averages | "Solar Choice Price Index, Oct 2026" |
| Policy documents | DCCEEW, Treasury, AER, energy.gov.au, SA Dept for Energy and Mining | see `policy_docs/INDEX.md` | Commonwealth material is generally CC BY 4.0. Check each document's notice. Not redistributed here | Title and page |

**Newer ABS releases.** The pipeline loads the newest Census DataPack listed on the ABS DataPacks page
(`census_year=latest`), the newest SEIFA not newer than that Census, and the matching ASGS boundary edition if ABS publishes
it. The table above describes the 2021 releases loaded today. When the 2026 Census is published (due June 2027), check
its copyright notice (ABS material is CC BY 4.0 today) and change the year in the attribution. `abs_release.json` in the volume records
the releases actually loaded. See "When the 2026 Census arrives" in the README.

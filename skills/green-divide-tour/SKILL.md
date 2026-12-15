---
name: green-divide-tour
description: Give a guided, accurate tour of the Adelaide Green Divide product (real public data on rooftop solar, home batteries, EVs, fuel and the live SA grid by postcode) and navigate to its parts. Use when asked to explain the pipeline, the gold tables or metric view, the Genie agent, the geo app, the refresh jobs, or "show me / open / take me to" any of them.
---

# Adelaide Green Divide: product tour

Story: "The sun doesn't discriminate. The plug does." Solar is spread evenly across rich and poor Adelaide postcodes; batteries 1.5x and EVs 4.6x higher in the most advantaged fifth. The main EV barrier is upfront cost, not chargers.

Workspace: {{HOST}} (workspace id {{WORKSPACE_ID}}, warehouse `{{WAREHOUSE_ID}}`). Catalog `{{CATALOG}}`, schemas `{{BRONZE}}`, `{{SILVER}}`, `{{GOLD}}`. Code root (deployed bundle): `{{CODE_ROOT}}`.

## Tour order (explain each in 2-3 sentences, then give its link)

1. **Sources (all real, public).** ABS Census 2021 + SEIFA 2021 (postcode/POA), CER small-scale solar (2001 to Aug 2026) and home batteries (since 1 Jul 2025), BITRE Road Vehicles (31 Jan 2026), Open Charge Map chargers, ABS POA boundaries, AEMO NEMWeb 5-minute prices and rooftop PV, AIP weekly Adelaide fuel prices, DCCEEW petroleum statistics.
2. **Pipeline (notebooks, medallion).**
   - `00_download_sources`, `01_ingest_medallion`: Census, SEIFA, BITRE, CER 2011+, chargers, boundaries -> `{{GOLD}}.suburb_energy_equity`, `{{GOLD}}.suburb_energy_equity_map` (UC GEOMETRY).
   - `03_solar_battery`: % of homes with solar, kW, batteries -> `{{GOLD}}.suburb_solar_battery`.
   - `04_fuel_economics`: fuel prices, fuel security, car costs incl. stamp duty and rego -> `{{GOLD}}.suburb_fuel_exposure`, `{{GOLD}}.vehicle_cost_comparison`, `{{GOLD}}.sa_ev_fuel_displacement`; flags `fleet_skew`, `fuel_estimate_unreliable`.
   - `05_crawl_vehicle_offers`: weekly check of car brand pages listed in `data/vehicle_sources.csv` (robots.txt respected); `ai_query` extracts prices, kept only if the price appears verbatim on the page -> `{{BRONZE}}.vehicle_offers_history`, `{{GOLD}}.vehicle_offers_current`.
   - `02_story_v2`: `{{GOLD}}.suburb_profile` (one row per postcode, every measure), metric view `{{GOLD}}.suburb_metrics` (home-weighted), `{{GOLD}}.suburb_barrier_diagnosis`, `{{GOLD}}.fast_charger_coverage` (ST_Buffer 5 km in EPSG:7855, ST_Union_Agg, ST_Intersection).
   - `10_aemo_grid_ingest`: live SA grid (daily by default; can run every 15 min) -> `{{GOLD}}.sa_grid_5min`, `{{GOLD}}.sa_grid_daily`, `{{GOLD}}.sa_grid_now`.
3. **Jobs.** Setup / monthly full refresh `{{JOB_SETUP}}`; weekly refresh `{{JOB_WEEKLY}}` (Tue 10:00 Adelaide: solar_battery -> crawl_vehicle_offers -> fuel_economics -> story_v2); AEMO grid feed `{{JOB_AEMO}}` (daily by default).
4. **Semantic layer.** Metric view `{{GOLD}}.suburb_metrics`: MEASURE(pct_homes_with_solar), MEASURE(batteries_per_1000_homes), MEASURE(evs_per_1000_homes), MEASURE(est_fuel_spend_per_home), MEASURE(homes). Rates are sums of counts over sums of homes, never averages of suburb rates. Filter `household_rates_reliable` for rankings.
5. **Genie agents.** "Adelaide Green Divide" `{{AGENT_ID}}` (business context, facts-only rule, example SQL; config as code in `src/notebooks/genie_agents.py`). "Adelaide Green Divide (raw tables, no business context)" `{{RAW_AGENT_ID}}` is the deliberate "before".
6. **Geo app** `green-divide-geo`: {{APP_URL}} (FastAPI + MapLibre; every layer is Databricks SQL, incl. live spatial SQL for charger reach). Code `src/app/main.py`, `src/app/static/index.html`.
7. **Genie One** (router across agents and documents): {{HOST}}/one?o={{WORKSPACE_ID}}
8. **Policy documents** (optional, your own Google Drive): folder "{{POLICY_FOLDER}}".

## Links to give when asked to navigate
- Notebook: `{{HOST}}/#workspace{{CODE_ROOT}}/src/notebooks/<name>`
- Job: `{{HOST}}/jobs/<job_id>?o={{WORKSPACE_ID}}`
- Table: `{{HOST}}/explore/data/{{CATALOG}}/{{GOLD}}/<table>?o={{WORKSPACE_ID}}`
- Genie agent: `{{HOST}}/genie/rooms/{{AGENT_ID}}?o={{WORKSPACE_ID}}`

## Headline numbers (verify live before quoting; see trace-green-divide-metric)
Least vs most advantaged fifth, home-weighted, reliable postcodes: solar 67% vs 60%; batteries 74 vs 109 per 1,000 homes; EVs 14 vs 65 per 1,000 homes (4.6x). By region: North 18.5, West 26.7, South 31.1, East & Hills 53.4 EVs per 1,000 homes; by distance from the city 39.2 (0-10 km), 26.2 (10-20 km), 17.7 (20+ km). Main barrier by homes: upfront cost 163,848; charger access 77,040; home charging 32,575.

App layers (exact): Solar vs EVs (split), Homes with solar, Batteries per 1,000 homes, EVs per 1,000 homes, Fuel bill % of income, What's holding EVs back; toggles 5 km fast-charger reach, Fast chargers, 3D EV uptake; suburb search; live SA grid tile. Barrier categories are exactly: charger_access, home_charging, upfront_cost, none (not behind), other (behind, no rule applies), data_artefact. There is no "multiple barriers" category; `barrier_count` shows how many apply.

## Rules
- Real data only. Never invent numbers; if you quote one, say which table it came from, and prefer running the query.
- Say "estimate" for solar share and fuel spend, and name the assumption (ABS SMVU 2020: 11,100 km/yr, 11.1 L/100km).
- Read-only during a tour: don't edit notebooks, tables, jobs or the agent unless asked.
- When running Databricks CLI commands, run each `databricks ...` command on its own (not chained with && or pipes) and add `--profile <your profile>` if you use one.

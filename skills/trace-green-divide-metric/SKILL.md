---
name: trace-green-divide-metric
description: Trace any Adelaide Green Divide number (solar %, batteries, EVs per 1,000 homes, fuel % of income, charger distance or coverage, barrier, grid price) from the public source through the notebook, gold table and metric view to the Genie agent and the app, and recompute it live. Use for "where does this number come from", lineage, denominators, freshness, flags or "prove it".
---

# Trace a Green Divide metric

## 1. Find the metric
| Displayed as | Column / measure | Built in | Source (publisher, cut-off) |
|---|---|---|---|
| Homes with solar (est.) | `pct_homes_with_solar_est`; MEASURE(pct_homes_with_solar) | `03_solar_battery` | CER SGU solar 2001 to Aug 2026 / ABS 2021 homes, capped at 100% |
| Batteries per 1,000 homes | `batteries_per_1000_homes` | `03_solar_battery` | CER SGU batteries since 1 Jul 2025 |
| EVs per 1,000 homes | `ev_per_1000_households`; MEASURE(evs_per_1000_homes) | `01_ingest_medallion` | BITRE Road Vehicles 31 Jan 2026 (BEV/FCEV) / 2021 homes |
| Fuel bill, % of income | `est_fuel_spend_pct_of_median_income` | `04_fuel_economics` | BITRE cars x 11,100 km x 11.1 L/100km (ABS SMVU 2020) x AIP price / ABS income |
| Car price on the road | `price_on_road`, `price_basis`, `price_checked_date` | `05_crawl_vehicle_offers` + `04_fuel_economics` | brand pages in `data/vehicle_sources.csv` (accepted only if the price is on the page), else list price (`data/vehicle_models.csv`) + SA stamp duty + rego |
| Nearest fast charger | `nearest_fast_charger_km` | `01_ingest_medallion` | Open Charge Map, >= 50 kW, haversine (upper bound) |
| 5 km charger reach | `pct_area_within_5km_fast` | `02_story_v2` | ST_Buffer 5,000 m in EPSG:7855, ST_Union_Agg, ST_Intersection / ST_Area |
| Main barrier | `primary_barrier` | `02_story_v2` | rules on Census + charger distance (see column comment) |
| SEIFA quintile | `seifa_quintile` | `02_story_v2` | NTILE(5) by SEIFA IRSAD among reliable postcodes |
| Grid price / negative hours | `{{GOLD}}.sa_grid_5min`, `{{GOLD}}.sa_grid_daily` | `10_aemo_grid_ingest` | AEMO NEMWeb, NEM time (AEST) converted to Adelaide time |

Notebooks are in `src/notebooks/` (repo) or `{{CODE_ROOT}}/src/notebooks` (workspace).

## 2. Read the definition
Read the column comment (`DESCRIBE TABLE EXTENDED {{CATALOG}}.{{GOLD}}.suburb_profile`) and the SQL in the notebook that builds it. Note every filter, denominator, cap and NULL rule. Never infer an undocumented step.

## 3. Recompute it live
Run SQL on warehouse `{{WAREHOUSE_ID}}`. City-wide or by quintile:
```sql
SELECT seifa_quintile, MEASURE(homes), MEASURE(pct_homes_with_solar), MEASURE(batteries_per_1000_homes), MEASURE(evs_per_1000_homes)
FROM {{CATALOG}}.{{GOLD}}.suburb_metrics WHERE household_rates_reliable GROUP BY ALL ORDER BY 1
```
One postcode:
```sql
SELECT * FROM {{CATALOG}}.{{GOLD}}.suburb_profile WHERE poa_code = '5112'
```
With the CLI: `databricks experimental aitools tools query "<SQL>"` (run it on its own, not chained).

## 4. Show where it surfaces
- Genie agent: `src/notebooks/genie_agents.py` (instructions, example SQL, table list).
- App: `src/app/main.py` endpoint (`/api/headline` reads the metric view; `/api/suburbs` joins the gold tables) and `src/app/static/index.html` (METRICS, select()).

## 5. Report
Lineage as: publisher file -> bronze table -> gold column -> metric view / Genie -> app. Then the caveats that apply:
- Census homes are 2021; vehicles 2026; solar Aug 2026 (stale denominators -> `solar_estimate_unreliable`).
- BITRE counts the registered owner's postcode -> `fleet_skew` (5000, 5031, 5094).
- Open Charge Map is incomplete: distances are upper bounds, coverage a lower bound.
- AEMO is state-wide (SA1), never per suburb.

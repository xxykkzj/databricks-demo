"""
Genie agent definitions as code (used by 20_create_agents).

    business_agent(catalog, prefix, abs_release)  "Adelaide Green Divide": tables, synonyms, instructions and example SQL.
                                     abs_release (sources.read_abs_release) sets the Census, SEIFA and ASGS years quoted.
    raw_agent(catalog, prefix)       "... (raw tables, no business context)": the deliberate "before" in the demo.

Print a definition locally:  python3 genie_agents.py <catalog> [schema_prefix]
"""
import json
import sys

BUSINESS_DESCRIPTION = ("Adelaide solar, batteries, EVs, fuel and the live SA grid by postcode, with business definitions. Facts only.")
RAW_DESCRIPTION = "Tables only, intentionally without semantic guidance."


def hex_id(prefix, i):
    return f"{prefix}{i:031x}"


def business_agent(catalog, prefix="", abs_release=None):
    release = abs_release or {}
    CY, SY, AY = release.get("census_year", 2021), release.get("seifa_year", 2021), release.get("asgs_year", 2021)
    B, G = f"{catalog}.{prefix}bronze", f"{catalog}.{prefix}gold"
    P, M = f"{G}.suburb_profile", f"{G}.suburb_metrics"
    TABLES = {
        f"{G}.suburb_profile": {
            "pct_homes_with_solar_est": ["solar adoption", "rooftop solar", "homes with solar", "solar uptake", "PV"],
            "batteries_per_1000_homes": ["battery uptake", "home batteries", "battery adoption"],
            "ev_per_1000_households": ["EV uptake", "EV adoption", "electric cars", "EV ownership"],
            "seifa_quintile": ["advantage fifth", "SEIFA quintile", "socio-economic group", "rich vs poor"],
            "primary_barrier": ["main barrier", "what's holding EVs back", "EV barrier"],
            "est_fuel_spend_pct_of_median_income": ["fuel burden", "fuel bill share", "petrol cost share of income"],
            "nearest_fast_charger_km": ["charger distance", "distance", "fast charger access"],
            "pct_area_within_5km_fast": ["charger coverage", "5 km reach"],
            "household_rates_reliable": ["reliable", "exclude artefacts"],
            "suburb_label": ["suburb", "suburb name", "locality"],
            "poa_code": ["postcode", "POA", "postal area"],
            "seifa_score": ["SEIFA", "IRSAD", "disadvantage score"],
            "median_income": ["household income", "Census income", f"{CY} income"],
            "ato_median_taxable_income": ["income", "taxable income", "latest income", "ATO income", "2023-24 income", "what people earn"],
            "ato_income_quintile": ["income fifth", "income quintile", "income group", "low vs high income"],
            "ato_median_income_growth_pct_since_2013_14": ["income growth", "wage growth", "income change since 2013-14"],
            "ato_pct_with_net_rent": ["investment property", "landlords", "rental property owners"],
            "pct_renters": ["renters", "rental share", "tenants"],
            "pct_apartments": ["apartments", "flats", "units"],
            "region": ["north", "northern suburbs", "west", "western suburbs", "south", "southern suburbs", "east",
                       "eastern suburbs", "hills", "Adelaide Hills", "area of Adelaide"],
            "distance_band": ["distance from the city", "how far from the CBD", "outer suburbs", "inner suburbs"],
        },
        f"{G}.suburb_metrics": {},
        f"{G}.fast_charger_locations": {},
        f"{G}.vehicle_cost_comparison": {"price_on_road": ["drive-away price", "car price"],
                                               "energy_cost_per_year": ["running cost", "fuel cost", "charging cost"]},
        f"{G}.fuel_price_adelaide_weekly": {"ulp_cpl": ["petrol price", "unleaded price"], "diesel_cpl": ["diesel price"]},
        f"{G}.sa_fuel_security_monthly": {},
        f"{G}.sa_ev_fuel_displacement": {},
        f"{G}.sa_grid_daily": {"negative_price_hours": ["free power hours", "negative prices"]},
        f"{G}.sa_grid_5min": {},
        f"{B}.ref_assumptions": {},
        f"{B}.ref_charging_tariffs": {},
        f"{B}.dim_vehicle_models": {},
        f"{G}.vehicle_offers_current": {},
    }

    INSTRUCTIONS = [
        # 1. Facts only (most important).
        "FACTS ONLY: use only numbers that come from the tables in this agent. Never introduce outside figures, industry benchmarks, "
        "costs or growth scenarios that aren't in the data. If a question needs a figure the data doesn't have (for example charger "
        "installation cost, site capacity, traffic or future EV growth), say clearly that it isn't in the governed data and name what "
        "would be needed. Every estimate must name its assumption and source table. Label any recommendation as a suggestion, not a finding.",
        # 2. Which table.
        f"Use {P} for anything about a suburb or postcode (one row per postcode, every measure). Use the metric view {M} for "
        "city-wide, quintile or group rates: MEASURE(pct_homes_with_solar), MEASURE(batteries_per_1000_homes), MEASURE(evs_per_1000_homes), "
        "MEASURE(est_fuel_spend_per_home), MEASURE(homes). These are home-weighted (sum of counts / sum of homes). Never average suburb rates.",
        # 3. Reliability.
        "Rankings, quintiles and city-wide rates must filter household_rates_reliable = true, and say that growth estates and "
        "dealer-fleet postcodes were excluded. fleet_skew postcodes (e.g. 5000, 5031, 5094) count dealer or "
        "business EVs registered there, not households. For fuel-spend rankings also exclude fuel_estimate_unreliable = true.",
        "Never say a suburb is the lowest or highest unless the SQL ranked all postcodes. Quote ev_rank_lowest_first and postcodes_total "
        "(e.g. 'postcode 5112 is 4th lowest of 126'). postcodes_total counts ALL postcodes (126), not only reliable ones.",
        "For any 'highest' or 'top' ranking, show the top 5, then name the flagged postcodes that would otherwise have ranked "
        "(e.g. 'postcode 5031, 176 per 1,000, excluded: dealer and business fleets registered there'). Note when a postcode has fewer "
        "than 500 homes, because small postcodes swing on a handful of cars.",
        # 4. Definitions.
        f"Solar adoption = pct_homes_with_solar_est (an upper-bound estimate: CER systems since 2001 / {CY} Census homes). Batteries are counted "
        f"only since 1 July 2025 (Cheaper Home Batteries Program). EV uptake = ev_per_1000_households (BITRE, 31 Jan 2026, per {CY} Census home). "
        "Lower seifa_score = more disadvantaged; seifa_quintile 1 = least advantaged fifth, 5 = most.",
        "Access means fast-charger distance AND the ability to charge at home, not distance alone. Charger distances are upper bounds and "
        "coverage a lower bound: Open Charge Map is community data and incomplete. Distance means nearest_fast_charger_km unless the user "
        "says CBD or city (then distance_to_cbd_km).",
        "primary_barrier: upfront_cost (bottom 40% of homes by income), home_charging (>= 35% renters or >= 20% apartments), charger_access "
        "(nearest fast charger > 5 km), none (not behind the metro EV rate), other, data_artefact (exclude). Always show which barrier "
        "flags are true alongside the primary one.",
        # 5. Fuel and car economics.
        "Fuel spend, litres and CO2 per suburb are ESTIMATES assuming the Australian average 11,100 km a year at 11.1 L/100km (ABS SMVU 2020) "
        "and the latest AIP Adelaide pump price. Always say 'estimated' and name the assumption.",
        "Car prices: price_on_road is either the cheapest current advertised drive-away offer from the weekly crawl or, if none is current, "
        "the manufacturer list price + SA stamp duty + first-year rego/CTP (dealer delivery extra). Always quote price_basis and "
        "price_checked_date with any car price. Drive-away prices include rego, CTP, stamp duty and dealer delivery. "
        f"{G}.vehicle_offers_current lists every current advertised price found by the crawl, including cars not in the cost comparison.",
        "RENTERS and apartment dwellers usually can't charge at home. For any question about renters, apartments or households without "
        "off-street parking, use only vehicle_cost_comparison rows where scenario LIKE 'public_dc%' (public fast chargers), never the home_ "
        "rows, and say why. Show the homeowner figure alongside for contrast.",
        # 6. Grid.
        "AEMO grid data is for the whole SA region, never per suburb; say so when it's combined with suburb data. Prices are wholesale "
        "$/MWh, not household tariffs. Use settlement_ts_adelaide for time of day; midday = 11:00-15:59 Adelaide time. Only count complete "
        "days (intervals >= 276; 4 Oct 2026 had 276 because of daylight saving) in daily averages.",
        f"REGIONS: region is the ABS ASGS {AY} SA4 that contains each postcode's centroid: North, West, South, East & Hills (ABS "
        "'Adelaide - Central and Hills', which also holds the CBD and inner east), plus 'Outside Greater Adelaide'. Map northern / western / "
        "southern / eastern suburbs and the Hills to these. distance_band ('0-10 km', '10-20 km', '20+ km') is the straight-line distance "
        "from the postcode centroid to the Adelaide GPO. For a region or distance question, roll up with the metric view (home-weighted, "
        "household_rates_reliable = true) and answer at region level: don't list suburbs unless asked.",
        "INCOME: ato_median_taxable_income is the ATO median taxable income per individual who lodged a tax return in the latest income "
        "year (ato_income_year, e.g. 2023-24). It counts individuals, not households, and leaves out people who don't lodge; postcodes "
        f"with 200 lodgments or fewer are not published (ato_income_available = false). median_income is the {CY} Census household "
        "income. Say which one you used. For income-group comparisons use the metric view by ato_income_quintile (1 = lowest income) with "
        "household_rates_reliable = true; MEASURE(ato_average_taxable_income) is the true average per lodger. Growth since 2013-14 is in "
        "nominal dollars (not inflation-adjusted).",
        f"Always identify places by suburb name and postcode, and give the data date (Census {CY}, SEIFA {SY}, BITRE Jan 2026, CER Aug 2026).",
    ]
    if CY != SY:
        INSTRUCTIONS.append(
            f"RELEASES: the homes, renters and household income come from the {CY} Census but seifa_score, irsad_decile and "
            f"seifa_quintile still come from SEIFA {SY} (years_mismatch = true; SEIFA follows each Census by about a year). Say so "
            "whenever an answer combines SEIFA groupings with Census counts, or use ato_income_quintile instead.")

    EXAMPLES = [
        ("What share of homes have solar, by SEIFA quintile?",
         f"SELECT seifa_quintile, MEASURE(homes) AS homes, MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est\n"
         f"FROM {M} WHERE household_rates_reliable GROUP BY seifa_quintile ORDER BY seifa_quintile"),
        ("Is EV ownership a rich-suburb thing?",
         f"SELECT seifa_quintile, MEASURE(homes) AS homes, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes\n"
         f"FROM {M} WHERE household_rates_reliable GROUP BY seifa_quintile ORDER BY seifa_quintile"),
        ("Do wealthier suburbs buy more home batteries?",
         f"SELECT seifa_quintile, MEASURE(batteries_per_1000_homes) AS batteries_per_1000_homes, MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est\n"
         f"FROM {M} WHERE household_rates_reliable GROUP BY seifa_quintile ORDER BY seifa_quintile"),
        ("Would a fast charger fix postcode 5112, compared with 5066?",
         f"SELECT poa_code, suburb_label, ev_per_1000_households, ev_rank_lowest_first, postcodes_total, nearest_fast_charger_km,\n"
         f"       pct_area_within_5km_fast, pct_renters, pct_apartments, median_income, barrier_charger_access, barrier_home_charging,\n"
         f"       barrier_upfront_cost, primary_barrier\nFROM {P} WHERE poa_code IN ('5112', '5066') ORDER BY poa_code"),
        ("What's holding back EV uptake in each suburb?",
         f"SELECT primary_barrier, COUNT(*) AS postcodes, SUM(occupied_dwellings) AS homes, SUM(households_behind) AS homes_behind\n"
         f"FROM {P} GROUP BY primary_barrier ORDER BY homes DESC"),
        ("Where would 5 km fast-charger coverage reach the most households that are behind?",
         f"SELECT poa_code, suburb_label, households_behind, pct_area_within_5km_fast, nearest_fast_charger_km, primary_barrier\n"
         f"FROM {P} WHERE household_rates_reliable AND households_behind > 0 AND barrier_charger_access\n"
         f"ORDER BY households_behind * (100 - COALESCE(pct_area_within_5km_fast, 0)) DESC LIMIT 10"),
        ("Which suburb has the highest EV uptake?",
         f"SELECT poa_code, suburb_label, occupied_dwellings, ev_per_1000_households, household_rates_reliable, fleet_skew, solar_estimate_unreliable\n"
         f"FROM {P} ORDER BY ev_per_1000_households DESC LIMIT 8"),
        ("How many hours was SA's electricity price negative in the last 30 days?",
         f"SELECT COUNT(*) AS days, ROUND(SUM(negative_price_hours), 0) AS negative_price_hours\nFROM {G}.sa_grid_daily\n"
         f"WHERE day_adelaide >= current_date() - INTERVAL 30 DAYS AND intervals >= 276"),
        ("What does power cost at midday versus the evening?",
         f"SELECT ROUND(AVG(midday_avg_price_per_mwh), 1) AS midday_avg_per_mwh, ROUND(AVG(evening_avg_price_per_mwh), 1) AS evening_avg_per_mwh,\n"
         f"       COUNT(*) AS complete_days\nFROM {G}.sa_grid_daily WHERE intervals >= 276"),
        ("How much would a household save by switching to the cheapest EV?",
         f"SELECT make, model, price_on_road, prices_checked, offer_expiry, charging_option, who_can_use, energy_cost_per_year, tonnes_co2e_per_year\n"
         f"FROM {G}.vehicle_cost_comparison WHERE model IN ('MG3', 'Atto 1') ORDER BY energy_cost_per_year DESC"),
        ("How much would a renter save by switching from the cheapest petrol car to the cheapest EV?",
         f"WITH petrol AS (SELECT price_on_road, energy_cost_per_year FROM {G}.vehicle_cost_comparison WHERE scenario = 'petrol'\n"
         f"                ORDER BY price_on_road LIMIT 1),\n"
         f"     ev AS (SELECT model, scenario, charging_option, price_on_road, energy_cost_per_year, prices_checked, offer_expiry\n"
         f"            FROM {G}.vehicle_cost_comparison WHERE fuel <> 'Petrol' AND energy_cost_per_year IS NOT NULL\n"
         f"            QUALIFY price_on_road = MIN(price_on_road) OVER ())\n"
         f"SELECT ev.model, ev.charging_option, ev.scenario LIKE 'public_dc%' AS renter_option, ev.price_on_road, petrol.energy_cost_per_year AS petrol_cost_per_year,\n"
         f"       ev.energy_cost_per_year AS ev_cost_per_year, petrol.energy_cost_per_year - ev.energy_cost_per_year AS saving_per_year, ev.prices_checked\n"
         f"FROM ev CROSS JOIN petrol WHERE ev.scenario IN ('public_dc_offpeak', 'public_dc_peak', 'home_solar_soak') ORDER BY saving_per_year"),
        ("How much petrol do South Australia's EVs already save?",
         f"SELECT sa_electric_passenger_cars, est_ml_petrol_avoided_per_year, est_avoided_as_pct_of_sa_petrol_sales,\n"
         f"       est_petrol_spend_avoided_m_aud_per_year, est_tonnes_co2e_avoided_per_year, aus_iea_days_import_cover, fuel_price_week_ending\n"
         f"FROM {G}.sa_ev_fuel_displacement"),
        ("Would a fast charger fix the north?",
         f"SELECT region, SUM(occupied_dwellings) AS homes,\n"
         f"       ROUND(1000 * SUM(ev_registrations) / SUM(occupied_dwellings), 1) AS evs_per_1000_homes,\n"
         f"       ROUND(100 * SUM(homes_within_5km_fast_est) / SUM(occupied_dwellings), 1) AS pct_homes_within_5km_fast_charger,\n"
         f"       SUM(IF(primary_barrier = 'upfront_cost', occupied_dwellings, 0)) AS homes_upfront_cost,\n"
         f"       SUM(IF(primary_barrier = 'charger_access', occupied_dwellings, 0)) AS homes_charger_access,\n"
         f"       SUM(IF(primary_barrier = 'home_charging', occupied_dwellings, 0)) AS homes_home_charging\n"
         f"FROM {P} WHERE household_rates_reliable AND region <> 'Outside Greater Adelaide'\n"
         f"GROUP BY region ORDER BY region = 'North' DESC, region"),
        ("Compare the regions of Adelaide on solar, batteries and EVs.",
         f"SELECT region, MEASURE(homes) AS homes, MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est,\n"
         f"       MEASURE(batteries_per_1000_homes) AS batteries_per_1000_homes, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes,\n"
         f"       MEASURE(homes_behind_on_evs) AS homes_behind_on_evs\n"
         f"FROM {M} WHERE household_rates_reliable AND region <> 'Outside Greater Adelaide' GROUP BY region ORDER BY evs_per_1000_homes"),
        ("Which suburbs spend the biggest share of income on fuel?",
         f"SELECT poa_code, suburb_label, est_fuel_spend_per_home_per_year, est_fuel_spend_pct_of_median_income, median_income\n"
         f"FROM {P} WHERE NOT fuel_estimate_unreliable ORDER BY est_fuel_spend_pct_of_median_income DESC LIMIT 10"),
        ("Does the EV gap hold if we use the latest tax-return incomes instead of SEIFA?",
         f"SELECT ato_income_quintile, MEASURE(homes) AS homes, MEASURE(ato_average_taxable_income) AS avg_taxable_income,\n"
         f"       MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes\n"
         f"FROM {M} WHERE household_rates_reliable AND ato_income_quintile IS NOT NULL\n"
         f"GROUP BY ato_income_quintile ORDER BY ato_income_quintile"),
    ]

    SAMPLE_QUESTIONS = [
        "What share of homes have solar, by SEIFA quintile?",
        "Is EV ownership a rich-suburb thing?",
        "Would a fast charger fix the north?",
        "What's holding back EV uptake in each suburb?",
        "How much would a renter save by switching from the cheapest petrol car to the cheapest EV?",
    ]
    tables = []
    for ident in sorted(TABLES):
        entry = {"identifier": ident}
        syn = TABLES[ident]
        if syn:
            entry["column_configs"] = [{"column_name": col, "synonyms": sorted(syn[col])} for col in sorted(syn)]
        tables.append(entry)
    return {
        "version": 2,
        "config": {"sample_questions": [{"id": hex_id("1", i + 1), "question": [q]} for i, q in enumerate(SAMPLE_QUESTIONS)]},
        "data_sources": {"tables": tables},
        "instructions": {
            "text_instructions": [{"id": hex_id("3", 1), "content": [line + "\n" for line in INSTRUCTIONS]}],
            "example_question_sqls": [{"id": hex_id("2", i + 1), "question": [q], "sql": [sql]} for i, (q, sql) in enumerate(EXAMPLES)],
        },
    }


def raw_agent(catalog, prefix=""):
    """Same data, no business context: the gold table as first built and the raw CER solar series."""
    return {"version": 2, "data_sources": {"tables": [
        {"identifier": f"{catalog}.{prefix}gold.suburb_energy_equity"},
        {"identifier": f"{catalog}.{prefix}silver.solar_poa"},
    ]}}


if __name__ == "__main__":
    cat = sys.argv[1] if len(sys.argv) > 1 else "my_catalog"
    pre = sys.argv[2] if len(sys.argv) > 2 else ""
    print(json.dumps({"business": business_agent(cat, pre), "raw": raw_agent(cat, pre)}, indent=1))

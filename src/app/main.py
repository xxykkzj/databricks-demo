"""
Adelaide Green Divide: geo snapshot app.

Read-only map over the governed gold tables. Every layer is computed by Databricks SQL
(spatial functions on Unity Catalog GEOMETRY); the browser only draws.

  GET /api/suburbs   POA polygons (simplified in SQL) + suburb metrics + barrier diagnosis
  GET /api/chargers  fast chargers (Open Charge Map, >= 50 kW)
  GET /api/coverage  union of 5 km buffers around fast chargers, computed live (ST_Buffer in EPSG:7855)
  GET /api/headline  solar vs EV uptake by SEIFA quintile, home-weighted
  GET /api/grid      latest SA grid reading + last 24 h of 5-minute prices (AEMO NEMWeb)
  GET /api/config    links to the Genie Agents
  /api/room/*        Decision Room agent team (see room.py)
"""
import json
import os
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, StatementState
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

import room

# Set by the bundle (resources/app.yml): catalog, optional schema prefix, and the SQL warehouse resource.
CATALOG = os.environ["GD_CATALOG"]
GOLD_SCHEMA = os.environ.get("GD_GOLD_SCHEMA") or os.environ.get("GD_SCHEMA_PREFIX", "") + "gold"
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
GOLD = f"`{CATALOG}`.`{GOLD_SCHEMA}`"

app = FastAPI(title="Adelaide Green Divide")
app.include_router(room.router)
w = WorkspaceClient()
_cache: dict[str, tuple[float, object]] = {}


def query(sql: str) -> list[dict]:
    """Run SQL on the warehouse and return rows as dicts (handles polling and result chunks)."""
    res = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=WAREHOUSE_ID, wait_timeout="50s",
        format=Format.JSON_ARRAY, disposition=Disposition.INLINE)
    while res.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        res = w.statement_execution.get_statement(res.statement_id)
    if res.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{res.status.state}: {res.status.error.message if res.status.error else ''}")
    cols = [c.name for c in res.manifest.schema.columns]
    rows = list(res.result.data_array or [])
    chunk = res.result.next_chunk_index
    while chunk is not None:
        part = w.statement_execution.get_statement_result_chunk_n(res.statement_id, chunk)
        rows.extend(part.data_array or [])
        chunk = part.next_chunk_index
    return [dict(zip(cols, r)) for r in rows]


def cached(key: str, ttl: int, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    value = fn()
    _cache[key] = (time.time(), value)
    return value


def table_exists(name: str) -> bool:
    rows = query(f"""SELECT 1 FROM `{CATALOG}`.information_schema.tables
                     WHERE table_schema = '{GOLD_SCHEMA}' AND table_name = '{name}'""")
    return bool(rows)


def num(v):
    try:
        return None if v is None else float(v)
    except ValueError:
        return v


@app.get("/api/suburbs")
def suburbs():
    def build():
        has_barrier = table_exists("suburb_barrier_diagnosis")
        barrier_cols = ("b.primary_barrier, b.barrier_charger_access, b.barrier_home_charging, "
                        "b.barrier_upfront_cost, b.ev_gap_per_1000"
                        if has_barrier else
                        "CAST(NULL AS STRING) primary_barrier, NULL barrier_charger_access, "
                        "NULL barrier_home_charging, NULL barrier_upfront_cost, NULL ev_gap_per_1000")
        join = (f"LEFT JOIN {GOLD}.suburb_barrier_diagnosis b USING (poa_code)" if has_barrier else "")
        join += f" LEFT JOIN {GOLD}.suburb_solar_battery sb USING (poa_code)"
        join += f" LEFT JOIN {GOLD}.suburb_fuel_exposure fx USING (poa_code)"
        rows = query(f"""
            SELECT m.poa_code, m.suburb_label, m.seifa_score, m.irsad_decile, m.median_income,
                   m.pct_renters, m.pct_apartments, m.pct_car_commute, m.occupied_dwellings,
                   m.solar_penetration, m.ev_per_1000_households, m.nearest_fast_charger_km,
                   m.distance_to_cbd_km, {barrier_cols},
                   sb.pct_homes_with_solar_est, sb.homes_without_solar_est, sb.solar_estimate_unreliable,
                   sb.avg_solar_system_kw, sb.avg_new_solar_system_kw, sb.batteries_per_1000_homes,
                   sb.batteries_per_100_solar_homes, sb.avg_battery_kwh,
                   fx.fuel_cars_per_home, fx.est_fuel_spend_per_home_per_year, fx.est_fuel_spend_pct_of_median_income,
                   fx.fleet_skew, fx.fuel_estimate_unreliable, fx.registered_to_census_car_ratio,
                   st_asgeojson(st_simplify(m.boundary_geometry, 0.0008)) AS geojson
            FROM {GOLD}.suburb_energy_equity_map m {join}""")
        features = []
        for r in rows:
            geometry = r.pop("geojson")
            props = {k: (v if k in ("poa_code", "suburb_label", "primary_barrier") else num(v)) for k, v in r.items()}
            for flag in ("barrier_charger_access", "barrier_home_charging", "barrier_upfront_cost", "solar_estimate_unreliable",
                         "fleet_skew", "fuel_estimate_unreliable"):
                props[flag] = r[flag] == "true" if r[flag] is not None else None
            features.append({"type": "Feature", "id": int(r["poa_code"]), "properties": props,
                             "geometry": json.loads(geometry)})
        return {"type": "FeatureCollection", "features": features, "has_barrier": has_barrier}
    return cached("suburbs", 600, build)


@app.get("/api/chargers")
def chargers():
    def build():
        rows = query(f"""SELECT title, max_power_kw, latitude, longitude
                         FROM {GOLD}.fast_charger_locations""")
        return {"type": "FeatureCollection", "features": [
            {"type": "Feature", "properties": {"title": r["title"], "kw": num(r["max_power_kw"])},
             "geometry": {"type": "Point", "coordinates": [num(r["longitude"]), num(r["latitude"])]}}
            for r in rows]}
    return cached("chargers", 600, build)


@app.get("/api/coverage")
def coverage():
    def build():
        rows = query(f"""
            SELECT st_asgeojson(st_transform(st_union_agg(
                     st_buffer(st_transform(st_point(longitude, latitude, 4326), 7855), 5000)), 4326)) AS g
            FROM {GOLD}.fast_charger_locations""")
        return {"type": "Feature", "properties": {"radius_km": 5},
                "geometry": json.loads(rows[0]["g"])}
    return cached("coverage", 600, build)


@app.get("/api/headline")
def headline():
    def build():
        # Same home-weighted measures Genie uses (metric view gold.suburb_metrics). Growth estates and fleet-skewed
        # postcodes are excluded (household_rates_reliable) so stale denominators and dealer fleets don't distort the ladder.
        rows = query(f"""
            SELECT seifa_quintile AS quintile, MEASURE(homes) AS homes, MEASURE(pct_homes_with_solar) AS pct_solar,
                   MEASURE(batteries_per_1000_homes) AS batt_per_1000, MEASURE(evs_per_1000_homes) AS ev_per_1000
            FROM {GOLD}.suburb_metrics WHERE household_rates_reliable
            GROUP BY seifa_quintile ORDER BY seifa_quintile""")
        return [{k: num(v) for k, v in r.items()} for r in rows]
    return cached("headline", 600, build)


@app.get("/api/economics")
def economics():
    def build():
        price = query(f"""SELECT string(week_ending) AS week_ending, ulp_cpl, diesel_cpl, string(compared_with_week) AS compared_with_week,
                                 ulp_change_vs_year_ago_pct, diesel_change_vs_year_ago_pct
                          FROM {GOLD}.fuel_price_adelaide_weekly ORDER BY week_ending DESC LIMIT 1""")[0]
        sa = query(f"SELECT * FROM {GOLD}.sa_ev_fuel_displacement")[0]
        cars = query(f"""SELECT make, model, variant, fuel, price_on_road, price_type, price_basis, string(price_checked_date) AS price_checked_date,
                                string(offer_expiry) AS offer_expiry, price_source_url,
                                efficiency_basis, scenario, charging_option, who_can_use, energy_cost_per_km,
                                energy_cost_per_year, tonnes_co2e_per_year, five_year_cost_price_plus_energy, prices_checked
                         FROM {GOLD}.vehicle_cost_comparison WHERE energy_cost_per_year IS NOT NULL
                         ORDER BY price_on_road, energy_cost_per_year""")
        keep_text = {"make", "model", "variant", "fuel", "price_type", "price_basis", "price_checked_date", "offer_expiry", "price_source_url", "efficiency_basis",
                     "scenario", "charging_option", "who_can_use", "prices_checked", "week_ending", "compared_with_week",
                     "latest_month", "fuel_price_week_ending"}
        clean = lambda r: {k: (v if k in keep_text else num(v)) for k, v in r.items()}
        return {"price": clean(price), "sa": clean(sa), "cars": [clean(c) for c in cars]}
    return cached("economics", 600, build)


@app.get("/api/grid")
def grid():
    def build():
        if not table_exists("sa_grid_5min"):
            return None
        now = query(f"SELECT * FROM {GOLD}.sa_grid_now")
        series = query(f"""
            SELECT date_format(settlement_ts_adelaide, 'yyyy-MM-dd HH:mm') AS t, rrp_per_mwh, rooftop_share_of_underlying_demand AS rooftop_share
            FROM {GOLD}.sa_grid_5min
            WHERE settlement_ts_nem > (SELECT MAX(settlement_ts_nem) FROM {GOLD}.sa_grid_5min) - INTERVAL 24 HOURS
            ORDER BY settlement_ts_nem""")
        days = query(f"""SELECT COUNT(*) days, ROUND(SUM(negative_price_hours), 0) neg_hours
                         FROM {GOLD}.sa_grid_daily
                         WHERE day_adelaide >= current_date() - INTERVAL 30 DAYS AND intervals >= 276""")
        latest = now[0] if now else {}
        return {"now": {k: (num(v) if k not in ("settlement_ts_nem", "settlement_ts_adelaide") else v)
                        for k, v in latest.items()},
                "series": [{"t": s["t"], "price": num(s["rrp_per_mwh"]), "rooftop_share": num(s["rooftop_share"])}
                           for s in series],
                "last30": {k: num(v) for k, v in days[0].items()}}
    return cached("grid", 120, build)


def agent_ids() -> dict:
    """Genie agent ids written by the setup job (20_create_agents) into gold.app_config."""
    if not table_exists("app_config"):
        return {}
    return {r["key"]: r["value"] for r in query(f"SELECT key, value FROM {GOLD}.app_config")}


def abs_release() -> dict:
    """Census and SEIFA years the pipeline loaded (gold.suburb_profile, written by 02_story_v2)."""
    columns = query(f"""SELECT column_name FROM `{CATALOG}`.information_schema.columns
                        WHERE table_schema = '{GOLD_SCHEMA}' AND table_name = 'suburb_profile' AND column_name = 'census_year'""")
    if not columns:
        return {"census_year": 2021, "seifa_year": 2021, "years_mismatch": False}
    row = query(f"SELECT census_year, seifa_year, years_mismatch FROM {GOLD}.suburb_profile LIMIT 1")[0]
    return {"census_year": int(row["census_year"]), "seifa_year": int(row["seifa_year"]),
            "years_mismatch": str(row["years_mismatch"]).lower() == "true"}


@app.get("/api/config")
def config():
    host = w.config.host.rstrip("/")
    workspace_id = cached("workspace_id", 86400, w.get_workspace_id)
    agent_id = cached("agent_ids", 600, agent_ids).get("genie_agent_space_id")
    agent_url = f"{host}/genie/rooms/{agent_id}?o={workspace_id}" if agent_id else f"{host}/genie?o={workspace_id}"
    # /one is Genie One. /one/chat?q= pre-fills a question (works today, not a documented URL contract).
    return {"genie_url": agent_url,
            "genie_one_url": f"{host}/one?o={workspace_id}",
            "genie_one_chat": f"{host}/one/chat?o={workspace_id}&q=",
            "catalog": CATALOG, "source_mode": os.environ.get("GD_SOURCE_MODE", "download"),
            **cached("abs_release", 600, abs_release)}


app.mount("/", StaticFiles(directory=os.path.join(os.path.dirname(__file__), "static"), html=True), name="static")

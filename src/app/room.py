"""
Decision Room: a small team of agents answers an EV / solar / battery question for one of two people.

  Resident      someone deciding whether solar, a battery or an EV can work for them (region, distance from the city, renter or owner)
  Policy-maker  someone deciding where a battery or EV discount would reach the homes being left behind

Lead (LLM) picks questions from a vetted menu -> in parallel: Data (the Genie business agent), Policy (vetted quotes from
official documents, each checked word for word against the PDF text in gold.policy_facts) and Impact (fixed SQL on the
metric view and gold tables) -> Writer (LLM, streamed). Every query the agents run is known-good; the LLM only chooses and
writes. Progress streams to the browser as server-sent events.

  GET /api/room/run?persona=&region=&band=&tenure=&q=   run the team (text/event-stream)
  GET /api/room/replay?persona=                          last completed run for that persona, or the recorded one
"""
import json
import os
import queue
import re
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

import requests
from databricks.sdk import WorkspaceClient
from fastapi import APIRouter
from fastapi.responses import JSONResponse, StreamingResponse

# Set by the bundle (resources/app.yml). The Genie agent id is written by the setup job to gold.app_config.
CATALOG = os.environ["GD_CATALOG"]
WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
LLM_ENDPOINT = os.environ["LLM_ENDPOINT"]
G = f"`{CATALOG}`.`{os.environ.get('GD_GOLD_SCHEMA') or os.environ.get('GD_SCHEMA_PREFIX', '') + 'gold'}`"
_genie_space_id = os.environ.get("GENIE_SPACE_ID", "")
M = f"{G}.suburb_metrics"
REPLAY_DIR = Path(__file__).parent / "replays"

router = APIRouter()
w = WorkspaceClient()
HOST = w.config.host.rstrip("/")

REGIONS = ["North", "West", "South", "East & Hills"]
BANDS = ["0-10 km", "10-20 km", "20+ km"]
TENURES = {"renter": "rent", "owner": "own my home"}

# Friendly model name for the flow strip, from the endpoint the app was deployed with (e.g. Qwen on Free Edition).
MODEL_LABEL = {"claude": "Claude", "qwen": "Qwen", "llama": "Llama", "gpt-oss": "GPT OSS", "gemma": "Gemma"}
MODEL = next((v for k, v in MODEL_LABEL.items() if k in os.environ.get("LLM_ENDPOINT", "")), "A foundation model")

AGENTS = {
    "lead":   {"name": "Lead", "uses": f"{MODEL} on Databricks: plans the work"},
    "data":   {"name": "Data", "uses": "Genie agent: Adelaide Green Divide"},
    "docs":   {"name": "Policy", "uses": "Official documents in a Unity Catalog volume"},
    "impact": {"name": "Impact", "uses": "SQL on the metric view"},
    "writer": {"name": "Writer", "uses": f"{MODEL} on Databricks: writes the answer"},
}

# Vetted Genie questions per persona (tested against the agent). {region}, {band}, {who} are filled from the inputs.
MENUS = {
    "resident": [
        "Compare the regions of Adelaide on solar, batteries and EVs.",
        "Would a fast charger fix the {region_q}?",
        "How do EVs per 1,000 homes change with distance from the city?",
        "How much would {who_q} save by switching from the cheapest petrol car to the cheapest EV?",
    ],
    "policy": [
        "Compare the regions of Adelaide on solar, batteries and EVs.",
        "What's holding back EV uptake across Adelaide? Count homes by main barrier.",
        "Is EV ownership a rich-suburb thing? Show EVs per 1,000 homes by SEIFA quintile.",
        "How do EVs per 1,000 homes change with distance from the city?",
    ],
}
DEFAULT_PICKS = {"resident": [1, 3], "policy": [0, 1, 2]}


# ── Databricks helpers ──────────────────────────────────────────────────────────
def _headers():
    h = w.config.authenticate()
    h["Content-Type"] = "application/json"
    return h


def llm(messages, max_tokens=3000, stream_cb=None):
    """Chat completion on a Databricks serving endpoint. Claude on Databricks rejects `temperature`; reasoning blocks are skipped."""
    body = {"messages": messages, "max_tokens": max_tokens, "stream": bool(stream_cb)}
    r = requests.post(f"{HOST}/serving-endpoints/{LLM_ENDPOINT}/invocations", headers=_headers(), json=body,
                      stream=bool(stream_cb), timeout=180)
    r.raise_for_status()
    r.encoding = "utf-8"
    if not stream_cb:
        content = r.json()["choices"][0]["message"]["content"]
        if isinstance(content, list):
            content = "".join(b.get("text", "") for b in content if b.get("type") == "text")
        return (content or "").replace("\u2014", "-")  # house style: no em dashes, whatever the model
    out = []
    for line in r.iter_lines(decode_unicode=True):
        if not line or not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            break
        try:
            delta = json.loads(data)["choices"][0]["delta"].get("content") or ""
        except (KeyError, IndexError, json.JSONDecodeError):
            continue
        if isinstance(delta, list):
            delta = "".join(b.get("text", "") for b in delta if b.get("type") == "text")
        delta = delta.replace("\u2014", "-")
        if delta:
            out.append(delta)
            stream_cb(delta)
    return "".join(out)


def sql(statement):
    r = w.api_client.do("POST", "/api/2.0/sql/statements", body={
        "warehouse_id": WAREHOUSE_ID, "statement": statement, "wait_timeout": "50s"})
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(1)
        r = w.api_client.do("GET", f'/api/2.0/sql/statements/{r["statement_id"]}')
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(r["status"].get("error", {}).get("message", "SQL failed"))
    cols = [c["name"] for c in r["manifest"]["schema"]["columns"]]
    return [dict(zip(cols, row)) for row in (r.get("result", {}).get("data_array") or [])]


def genie_space_id():
    global _genie_space_id
    if not _genie_space_id:
        rows = sql(f"SELECT value FROM {G}.app_config WHERE key = 'genie_agent_space_id'")
        _genie_space_id = rows[0]["value"] if rows else ""
    return _genie_space_id


def genie_ask(question):
    base = f"/api/2.0/genie/spaces/{genie_space_id()}"
    m = w.api_client.do("POST", f"{base}/start-conversation", body={"content": question})
    cid, mid = m["conversation_id"], m["message_id"]
    deadline = time.time() + 120
    while True:
        msg = w.api_client.do("GET", f"{base}/conversations/{cid}/messages/{mid}")
        if msg["status"] in ("COMPLETED", "FAILED", "CANCELLED") or time.time() > deadline:
            break
        time.sleep(2)
    out = {"status": msg["status"], "text": [], "sql": None, "columns": [], "rows": []}
    for a in msg.get("attachments") or []:
        if "text" in a:
            out["text"].append(a["text"]["content"])
        if "query" in a:
            out["sql"] = a["query"].get("query")
            res = w.api_client.do("GET", f'{base}/conversations/{cid}/messages/{mid}/attachments/{a["attachment_id"]}/query-result')
            sr = res.get("statement_response", {})
            out["columns"] = [c["name"] for c in sr.get("manifest", {}).get("schema", {}).get("columns", [])]
            out["rows"] = (sr.get("result", {}) or {}).get("data_array", [])[:10]
    return out


def num(v, nd=1):
    try:
        return round(float(v), nd)
    except (TypeError, ValueError):
        return None


# ── Fixed, vetted SQL for the Impact agent ──────────────────────────────────────
def esc(s):
    return s.replace("'", "''")


def impact_resident(region, band, tenure):
    regions = sql(f"""SELECT region, MEASURE(homes) AS homes, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes,
          MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est, MEASURE(batteries_per_1000_homes) AS batteries_per_1000_homes,
          ROUND(100 * MEASURE(homes_within_5km_fast_charger) / MEASURE(homes), 1) AS pct_homes_within_5km_fast_charger
        FROM {M} WHERE household_rates_reliable AND region <> 'Outside Greater Adelaide' GROUP BY region ORDER BY region""")
    area = sql(f"""SELECT COUNT(*) AS postcodes, SUM(occupied_dwellings) AS homes,
          ROUND(1000 * SUM(ev_registrations) / SUM(occupied_dwellings), 1) AS evs_per_1000_homes,
          ROUND(100 * SUM(LEAST(solar_systems_total, occupied_dwellings)) / SUM(occupied_dwellings), 1) AS pct_homes_with_solar_est,
          ROUND(1000 * SUM(batteries) / SUM(occupied_dwellings), 1) AS batteries_per_1000_homes,
          ROUND(100 * SUM(homes_within_5km_fast_est) / SUM(occupied_dwellings), 1) AS pct_homes_within_5km_fast_charger,
          ROUND(SUM(pct_renters * occupied_dwellings) / SUM(occupied_dwellings), 1) AS pct_renters,
          ROUND(SUM(pct_apartments * occupied_dwellings) / SUM(occupied_dwellings), 1) AS pct_apartments
        FROM {G}.suburb_profile
        WHERE household_rates_reliable AND region = '{esc(region)}' AND distance_band = '{esc(band)}'""")[0]
    barriers = sql(f"""SELECT primary_barrier, MEASURE(homes) AS homes FROM {M}
        WHERE household_rates_reliable AND region = '{esc(region)}' AND primary_barrier NOT IN ('data_artefact')
        GROUP BY primary_barrier ORDER BY homes DESC""")
    cars = sql(f"""SELECT make, model, fuel, scenario, charging_option, who_can_use, price_on_road, energy_cost_per_year,
          prices_checked, offer_expiry, price_source_url
        FROM {G}.vehicle_cost_comparison WHERE energy_cost_per_year IS NOT NULL""")
    solar_cost = sql(f"SELECT system_kw, installed_price_aud, index_date, source, basis, source_url FROM {G}.ref_solar_installed_cost ORDER BY system_kw")

    petrol = min((c for c in cars if c["fuel"] == "Petrol"), key=lambda c: float(c["price_on_road"]))
    evs = [c for c in cars if c["fuel"] == "Electric"]
    cheapest_ev_price = min(float(c["price_on_road"]) for c in evs)
    ev_rows = [c for c in evs if float(c["price_on_road"]) == cheapest_ev_price]
    scen = ["public_dc_offpeak", "public_dc_peak"] if tenure == "renter" else ["home_solar_soak", "home_offpeak_night", "public_dc_offpeak"]
    today = datetime.now(ZoneInfo("Australia/Adelaide")).date().isoformat()  # offers expire on Adelaide dates
    options = []
    for s in scen:
        row = next((c for c in ev_rows if c["scenario"] == s), None)
        if not row:
            continue
        gap = float(row["price_on_road"]) - float(petrol["price_on_road"])
        saving = float(petrol["energy_cost_per_year"]) - float(row["energy_cost_per_year"])
        if gap <= 0 and saving > 0:
            payback = "no extra upfront cost: saves from the first year"
        elif saving <= 0:
            payback = "no running-cost saving, so no payback"
        else:
            payback = f"about {gap / saving:.1f} years"
        options.append({"charging_option": row["charging_option"], "who_can_use": row["who_can_use"],
                        "ev": f'{row["make"]} {row["model"]}', "ev_price_on_road": float(row["price_on_road"]),
                        "petrol_car": f'{petrol["make"]} {petrol["model"]}', "petrol_price_on_road": float(petrol["price_on_road"]),
                        "upfront_price_gap": gap, "ev_energy_cost_per_year": float(row["energy_cost_per_year"]),
                        "petrol_energy_cost_per_year": float(petrol["energy_cost_per_year"]),
                        "saving_per_year_estimate": saving, "simple_payback": payback})
    offers = []
    for c in (petrol, ev_rows[0]):
        expired = bool(c["offer_expiry"]) and c["offer_expiry"] < today
        offers.append({"car": f'{c["make"]} {c["model"]}', "price_on_road": float(c["price_on_road"]), "prices_checked": c["prices_checked"],
                       "offer_expiry": c["offer_expiry"], "offer_expired": expired, "source": c["price_source_url"]})
    return {
        "inputs": {"region": region, "distance_band": band, "tenure": tenure},
        "your_area": {k: (num(v) if k not in ("postcodes", "homes") else int(float(v or 0))) for k, v in area.items()},
        "regions": [{k: (num(v) if k != "region" else v) for k, v in r.items()} for r in regions],
        "main_barriers_in_region": [{"barrier": b["primary_barrier"], "homes": int(float(b["homes"]))} for b in barriers],
        "ev_vs_petrol": options,
        "car_prices": offers,
        "km_assumption": "11,100 km a year (ABS Survey of Motor Vehicle Use 2020 average); petrol at the latest AIP Adelaide average price",
        "solar_installed_price": solar_cost,
        "not_in_data": ["installed cost of a home battery in Adelaide", "a solar or battery payback (depends on household usage and tariff)",
                        "anything about one household's own roof, parking or usage"],
    }


def impact_policy():
    regions = sql(f"""SELECT region, MEASURE(homes) AS homes, MEASURE(homes_behind_on_evs) AS homes_behind_on_evs,
          MEASURE(evs_per_1000_homes) AS evs_per_1000_homes, MEASURE(batteries_per_1000_homes) AS batteries_per_1000_homes,
          MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est,
          ROUND(100 * MEASURE(homes_within_5km_fast_charger) / MEASURE(homes), 1) AS pct_homes_within_5km_fast_charger
        FROM {M} WHERE household_rates_reliable AND region <> 'Outside Greater Adelaide' GROUP BY region ORDER BY homes_behind_on_evs DESC""")
    by_barrier = sql(f"""SELECT region, primary_barrier, MEASURE(homes_behind_on_evs) AS homes_behind
        FROM {M} WHERE household_rates_reliable AND region <> 'Outside Greater Adelaide'
          AND primary_barrier IN ('upfront_cost', 'charger_access', 'home_charging', 'other')
        GROUP BY region, primary_barrier ORDER BY region, homes_behind DESC""")
    ladder = sql(f"""SELECT seifa_quintile, MEASURE(homes) AS homes, MEASURE(pct_homes_with_solar) AS pct_homes_with_solar_est,
          MEASURE(batteries_per_1000_homes) AS batteries_per_1000_homes, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes
        FROM {M} WHERE household_rates_reliable GROUP BY seifa_quintile ORDER BY seifa_quintile""")
    bands = sql(f"""SELECT distance_band, MEASURE(homes) AS homes, MEASURE(evs_per_1000_homes) AS evs_per_1000_homes,
          MEASURE(homes_behind_on_evs) AS homes_behind_on_evs
        FROM {M} WHERE household_rates_reliable GROUP BY distance_band ORDER BY distance_band""")
    q1, q5 = ladder[0], ladder[-1]
    return {
        "regions": [{k: (num(v) if k != "region" else v) for k, v in r.items()} for r in regions],
        "homes_behind_by_region_and_barrier": [{"region": r["region"], "barrier": r["primary_barrier"],
                                                 "homes_behind": int(float(r["homes_behind"]))} for r in by_barrier],
        "energy_ladder_by_seifa_quintile": [{k: num(v) for k, v in r.items()} for r in ladder],
        "ev_gap_most_vs_least_advantaged": round(float(q5["evs_per_1000_homes"]) / float(q1["evs_per_1000_homes"]), 1),
        "battery_gap_most_vs_least_advantaged": round(float(q5["batteries_per_1000_homes"]) / float(q1["batteries_per_1000_homes"]), 1),
        "by_distance_from_city": [{k: (num(v) if k != "distance_band" else v) for k, v in r.items()} for r in bands],
        "notes": "Home-weighted; growth estates and dealer-fleet postcodes excluded. Homes behind = homes in postcodes below the metro EV rate.",
        "not_in_data": ["the cost of any program or charger build", "how many households would take up a discount", "forecasts"],
    }


# ── Policy agent: vetted quotes, chosen by the LLM ──────────────────────────────
COUNTERPOINTS = {"ecd_vertical": "ecd_counter", "ecd_horizontal": "ecd_counter", "sharer_nopanels": "sharer_caveat"}


def policy_facts():
    return sql(f"SELECT fact_id, title, quote, page, topics, counterpoint FROM {G}.policy_facts ORDER BY fact_id")


DOCS_PROMPT = """You choose which official policy quotes are relevant to a question. Return ONLY JSON:
{"fact_ids": [3 to 5 ids from the list], "why": "one sentence"}. An id is the text before the colon on each line,
as a string (e.g. "strata_tenant"), never a number. Choose for the person and their barrier: renters need landlord
or strata facts; upfront cost needs the EV discount and battery discount facts; free midday power needs the Solar Sharer facts."""


# ── Lead and Writer prompts ─────────────────────────────────────────────────────
LEAD_PROMPT = """You lead a small team answering an Adelaide EV, solar and battery question for a {who}.
Pick 2 or 3 questions for the Data agent (a Genie agent over governed data) from this MENU, by index:
{menu}
Return ONLY JSON: {{"picks": [indexes], "focus": "one short sentence on what the answer must cover"}}."""

RULES = """RULES (strict):
- Use only numbers and quotes from the EVIDENCE JSON. Never add outside figures, costs, forecasts or benchmarks.
- Never name a suburb or postcode. Talk about regions (North, West, South, East & Hills) and distance from the city.
- Quote policy only from evidence.policy, word for word in quotation marks, with the document title and page, e.g. (Treasury ECD review, p. 5).
  If you use a quote marked counterpoint=false that has a counterpoint in the evidence, include the counterpoint too.
- Never paraphrase a policy into a stronger claim. Don't say a program doesn't exist; say the documents here don't describe one.
- No claims about people beyond the data: no jobs, employers, attitudes or what someone can afford.
- Say "estimate" for solar share, fuel and running costs, and name the 11,100 km a year assumption once.
- If a car offer has expired (offer_expired true), say the advertised price has expired and may have changed.
- Australian spelling. No em dashes. Plain words. Under {words} words."""

WRITER_RESIDENT = """You write "Your options" for an Adelaide resident who {tenure_text}, in the {region} region, {band} from the city.
Facts only. Never tell them what to buy or say "you should"; lay out options and what the data and documents say.
Format (markdown):
## Your area in numbers
2-3 bullets comparing their region and distance band with the rest of Adelaide (EVs, solar, batteries, fast-charger reach, main barrier).
## Your options
### Electric car
Upfront price gap, yearly running-cost saving (estimate) and simple payback for their charging options, plus the relevant policy quotes.
### Solar
What the data shows for their area, the Adelaide installed price from the evidence (with source and date) if present, and the Solar Sharer quotes.
### Home battery
The battery data for their area and the Cheaper Home Batteries quote. Battery installed cost and payback are not in the data: say so.
## What isn't known
2-3 bullets from not_in_data.
""" + RULES

WRITER_POLICY = """You write a short briefing note for a South Australian policy-maker deciding where a battery or EV discount would
reach the homes being left behind. Facts only; options, not recommendations.
Format (markdown):
## Situation
1-2 sentences with the headline gaps (EVs and batteries, most vs least advantaged fifth).
## Evidence
3-4 bullets: homes behind on EVs by region and main barrier, distance from the city, fast-charger reach.
## What the current policies say
3 bullets with exact quotes and pages, including counterpoints.
## Options to consider
3 numbered options, each tied to a barrier in the evidence and a policy quote. No costs (none in the data).
## What isn't known
2 bullets from not_in_data.
""" + RULES


def run(persona, region, band, tenure, question, emit):
    t0 = time.time()

    def ev(agent, status, **kw):
        emit({"type": "agent", "agent": agent, "status": status, "t": round(time.time() - t0, 1), **kw})

    who_q = "a renter" if tenure == "renter" else "a home owner"
    region_q = {"North": "north", "West": "west", "South": "south", "East & Hills": "east and hills"}.get(region, region)
    menu = [m.format(region_q=region_q, who_q=who_q) for m in MENUS[persona]]

    # 1. Lead plans.
    ev("lead", "running", summary="Reading the question and planning")
    who = "resident" if persona == "resident" else "policy-maker"
    try:
        raw = llm([{"role": "system", "content": LEAD_PROMPT.format(who=who, menu="\n".join(f"{i}. {m}" for i, m in enumerate(menu)))},
                   {"role": "user", "content": question}], max_tokens=1500)
        plan = json.loads(re.search(r"\{.*\}", raw, re.S).group(0))
        picks = [i for i in plan.get("picks", []) if isinstance(i, int) and 0 <= i < len(menu)]
        picks = list(dict.fromkeys(picks))[:3] or DEFAULT_PICKS[persona]
        focus = plan.get("focus", "")
    except Exception:
        picks, focus = DEFAULT_PICKS[persona], ""
    qs = [menu[i] for i in picks]
    ev("lead", "done", summary=f"Plan: {len(qs)} Genie questions, policy quotes and impact numbers",
       detail={"questions": qs, "focus": focus})

    evidence = {"persona": who, "question": question, "inputs": {"region": region, "distance_band": band, "tenure": tenure}}

    def data_agent():
        ev("data", "running", summary=f"Asking the Genie agent {len(qs)} questions")
        results = [None] * len(qs)

        def one(i, q):
            try:
                results[i] = {"question": q, **genie_ask(q)}
            except Exception as e:  # noqa: BLE001
                results[i] = {"question": q, "error": str(e), "text": [], "columns": [], "rows": [], "sql": None}

        ts = [threading.Thread(target=one, args=(i, q)) for i, q in enumerate(qs)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        evidence["data"] = [{"question": r["question"], "answer": " ".join(r["text"])[:1500], "columns": r["columns"], "rows": r["rows"]}
                            for r in results]
        ok = sum(1 for r in results if not r.get("error") and r.get("status") == "COMPLETED")
        ev("data", "done" if ok else "error", summary=f"{ok} of {len(qs)} answered from governed tables",
           detail={"answers": [{"question": r["question"], "text": " ".join(r["text"]), "sql": r.get("sql"),
                                "columns": r["columns"], "rows": r["rows"]} for r in results]})

    def docs_agent():
        ev("docs", "running", summary="Choosing quotes from the official policy documents")
        try:
            facts = policy_facts()
            listing = "\n".join(f'{f["fact_id"]}: [{f["topics"]}] {f["title"]}: "{f["quote"][:110]}"' for f in facts)
            raw = llm([{"role": "system", "content": DOCS_PROMPT},
                       {"role": "user", "content": f"Person: {who} ({tenure if persona == 'resident' else ''}). Question: {question}\nQUOTES:\n{listing}"}],
                      max_tokens=1200)
            ids = json.loads(re.search(r"\{.*\}", raw, re.S).group(0)).get("fact_ids", [])
        except Exception:  # noqa: BLE001
            facts = facts if "facts" in locals() else policy_facts()
            ids = []
        by_id = {f["fact_id"]: f for f in facts}
        ids = [i for i in ids if isinstance(i, str) and i in by_id][:5]
        if not ids:  # the model gave no usable ids (some open models return positions): use the vetted defaults
            ids = [i for i in (["strata_tenant", "sharer_nopanels", "ecd_horizontal", "chbp_discount"] if persona == "resident"
                               else ["ecd_vertical", "ecd_horizontal", "chbp_discount", "sa_subsidy_end", "nevs_renters"])
                   if i in by_id]
        for i in list(ids):
            if i in COUNTERPOINTS and COUNTERPOINTS[i] not in ids:
                ids.append(COUNTERPOINTS[i])
        chosen = [{"title": by_id[i]["title"], "quote": by_id[i]["quote"], "page": int(by_id[i]["page"]),
                   "counterpoint": by_id[i]["counterpoint"] in (True, "true")} for i in ids]
        evidence["policy"] = chosen
        docs = sorted({c["title"].split(" (")[0] for c in chosen})
        ev("docs", "done", summary=f'{len(chosen)} quotes, checked word for word: {", ".join(docs)[:120]}', detail={"quotes": chosen})

    def impact_agent():
        ev("impact", "running", summary="Running vetted SQL on the metric view")
        try:
            if persona == "resident":
                imp = impact_resident(region, band, tenure)
                a = imp["your_area"]
                top = imp["main_barriers_in_region"][0]["barrier"].replace("_", " ") if imp["main_barriers_in_region"] else "n/a"
                ev_opt = imp["ev_vs_petrol"][0] if imp["ev_vs_petrol"] else None
                s = (f'{region}, {band}: {a["evs_per_1000_homes"]} EVs per 1,000 homes, {a["pct_homes_with_solar_est"]}% solar, '
                     f'{a["pct_renters"]}% renters. Top barrier: {top}.')
                if ev_opt:
                    s += f' EV saves about ${ev_opt["saving_per_year_estimate"]:,.0f} a year.'
            else:
                imp = impact_policy()
                top = imp["regions"][0]
                s = (f'Most homes behind on EVs: {top["region"]} ({int(top["homes_behind_on_evs"]):,}). '
                     f'EVs {imp["ev_gap_most_vs_least_advantaged"]}x, batteries {imp["battery_gap_most_vs_least_advantaged"]}x, most vs least advantaged.')
            evidence["impact"] = imp
            ev("impact", "done", summary=s, detail={"impact": imp})
        except Exception as e:  # noqa: BLE001
            evidence["impact"] = {"error": str(e)}
            ev("impact", "error", summary=f"SQL error: {e}"[:200])

    threads = [threading.Thread(target=f) for f in (data_agent, docs_agent, impact_agent)]
    [t.start() for t in threads]
    [t.join() for t in threads]

    # 5. Writer.
    ev("writer", "running", summary="Writing the answer")
    if persona == "resident":
        system = WRITER_RESIDENT.format(tenure_text="rents" if tenure == "renter" else "owns their home", region=region, band=band, words=420)
    else:
        system = WRITER_POLICY.format(words=380)
    try:
        llm([{"role": "system", "content": system},
             {"role": "user", "content": "QUESTION: " + question + "\nEVIDENCE:\n" + json.dumps(evidence, default=str)[:40000]}],
            max_tokens=3000, stream_cb=lambda d: emit({"type": "answer", "delta": d}))
        ev("writer", "done", summary=f"Answer ready in {round(time.time() - t0)} s")
    except Exception as e:  # noqa: BLE001
        ev("writer", "error", summary=f"LLM error: {e}"[:200])
    emit({"type": "done", "t": round(time.time() - t0, 1)})


# ── Routes ──────────────────────────────────────────────────────────────────────
LAST = {}


@router.get("/api/room/config")
def config():
    return {"agents": AGENTS, "regions": REGIONS, "bands": BANDS}


@router.get("/api/room/run")
def run_room(persona: str = "resident", region: str = "North", band: str = "20+ km", tenure: str = "renter", q: str = ""):
    persona = persona if persona in MENUS else "resident"
    region = region if region in REGIONS else "North"
    band = band if band in BANDS else "20+ km"
    tenure = tenure if tenure in TENURES else "renter"
    q = (q or "").strip()[:500] or "Can solar, a battery or an EV work for me, and what's the return?"
    qu: queue.Queue = queue.Queue()
    events = []

    def emit(e):
        events.append(e)
        qu.put(e)

    def worker():
        try:
            run(persona, region, band, tenure, q, emit)
        except Exception as e:  # noqa: BLE001
            emit({"type": "done", "error": str(e)})
        finally:
            if any(e.get("type") == "done" and not e.get("error") for e in events):
                LAST[persona] = {"inputs": {"persona": persona, "region": region, "band": band, "tenure": tenure, "q": q}, "events": events}
            qu.put(None)

    threading.Thread(target=worker, daemon=True).start()

    def stream():
        yield ": start\n\n"
        while True:
            try:
                e = qu.get(timeout=15)
            except queue.Empty:
                yield ": keepalive\n\n"
                continue
            if e is None:
                break
            yield f"data: {json.dumps(e, default=str)}\n\n"

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.get("/api/room/replay")
def replay(persona: str = "resident", recorded: bool = False):
    persona = persona if persona in MENUS else "resident"
    if LAST.get(persona) and not recorded:
        return JSONResponse(LAST[persona])
    f = REPLAY_DIR / f"{persona}.json"
    if f.exists():
        return JSONResponse(json.loads(f.read_text()))
    return JSONResponse({"inputs": {}, "events": []})

# Adelaide Green Divide

**Rooftop solar is spread evenly across Adelaide. Electric cars are not.**

Across 126 Adelaide postcodes, joining the 2021 Census, SEIFA, Clean Energy Regulator installations and BITRE vehicle
registrations shows:

| SEIFA fifth (1 = least advantaged) | Homes | Homes with solar (est.) | EVs per 1,000 homes | Home batteries per 1,000 homes |
|---|---|---|---|---|
| 1 | 128,093 | 66.7% | 14.3 | 74.2 |
| 3 | 115,218 | 62.0% | 28.4 | 85.7 |
| 5 | 59,323 | 59.8% | 65.3 | 109.1 |

The least advantaged fifth has slightly *more* solar than the most advantaged, but **4.6× fewer EVs**. The repo then
asks why, postcode by postcode (upfront cost, home charging for renters and apartments, or distance to a fast
charger), and what switching would cost a household depending on where it can charge. Home-weighted, reliable
postcodes only. Figures from the November 2026 build; your run will use the latest releases.

The gap is not an artefact of 2021 data. Grouping the same postcodes by the ATO's 2023-24 median taxable income instead
of SEIFA gives 15.7 EVs per 1,000 homes in the lowest-income fifth and 52.4 in the highest (`gold.suburb_income`).

Everything is real public data, downloaded by the pipeline from the publishers (see [DATA_SOURCES.md](DATA_SOURCES.md)).
Nothing is invented. The only data in the repo is a small South Australian extract of the 2021 Census and SEIFA
(CC BY 4.0), used only if ABS is down ([data/snapshots](data/snapshots/README.md)).

![The map: rooftop solar next to EVs per 1,000 homes for every Adelaide postcode, with the live SA grid and the energy ladder](docs/images/map.png)

| What's holding EVs back, with 5 km fast-charger reach | The Decision Room: five agents answer a resident's question |
|---|---|
| ![Main barrier per postcode and fast-charger reach](docs/images/map-barriers.png) | ![Decision Room answer with the vetted SQL results](docs/images/decision-room-answer.png) |

*Screenshots from a Databricks Free Edition deployment of this repo, 2 November 2026.*

## What gets deployed

One Databricks Asset Bundle creates:

| Resource | What it is |
|---|---|
| Schemas `bronze`, `silver`, `gold` (optionally prefixed) in **your** catalog, plus volume `bronze.raw_sources` | Medallion tables with source lineage on every bronze row |
| Job **setup and monthly refresh** | Downloads every source → bronze/silver/gold → metric view `gold.suburb_metrics` → policy facts → both Genie agents → app permissions → skills. Scheduled on the 2nd of each month |
| Job **weekly refresh** (Tue 10:00) | CER solar and batteries, the car-price check, AIP fuel prices, story tables |
| Job **AEMO grid feed** (daily 06:02) | SA wholesale price, demand and rooftop PV. For a live demo, set the cron to `0 2/15 * * * ?` (every 15 minutes) in `resources/jobs.yml` |
| Genie agent **Adelaide Green Divide** | Business context: definitions, reliability rules, a facts-only rule, 15 example queries (`src/notebooks/genie_agents.py`) |
| Genie agent **… (raw tables, no business context)** | The same data with no guidance. Ask both the same question to see why context matters |
| App (default `green-divide-geo`) | Map of every postcode, charger reach computed live with spatial SQL, the live grid tile, car costs, and the **Decision Room** tab |
| Skills in `/Workspace/Users/<you>/.assistant/skills` | `green-divide-tour`, `trace-green-divide-metric`, `check-green-divide-genie`, `answer-with-policy`, filled in with your catalog, ids and URLs, for Genie Code and Genie One |

All compute is serverless. Schedule times use the `timezone` variable (default `Australia/Adelaide`).

## Before you start (new to Databricks? start here)

You need four things on your laptop and one free account. About 10 minutes the first time.

**1. A Databricks workspace.** No workspace? Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition)
(free, no credit card). When it opens, copy the address from your browser's address bar, for example
`https://dbc-1234abcd-5678.cloud.databricks.com`. That's your **workspace URL**.

**2. The Databricks CLI** (the `databricks` command), version **0.285 or later**. Commands from the
[official install guide](https://docs.databricks.com/aws/en/dev-tools/cli/install):

| Your laptop | Install |
|---|---|
| macOS | `brew install databricks/tap/databricks` (needs [Homebrew](https://brew.sh)) |
| Linux | `curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh \| sh` (add `sudo` if `/usr/local/bin` isn't writable) |
| Windows | `winget install Databricks.DatabricksCLI`, then restart the terminal. `deploy.sh` is a bash script, so run it from [WSL](https://learn.microsoft.com/windows/wsl/install) (recommended) or Git Bash |

Check it with `databricks -v`. We tested deploys with v1.17.0; `bundle validate` also passes on 0.285, 0.290, 0.295 and
1.0. Older versions (0.280 and before) don't understand the app's `config` section, so the app wouldn't get its settings.
Upgrade with `brew upgrade databricks` or `winget upgrade Databricks.DatabricksCLI`.

**3. git and Python 3.9 or later.** Check with `git --version` and `python3 --version` (macOS ships Python 3.9). The
laptop scripts use only the Python standard library: there is nothing to `pip install`.

**4. Log the CLI in to your workspace.** A browser window opens; sign in the same way you sign in to the workspace.

```bash
databricks auth login --host <your workspace URL> --profile free
databricks current-user me --profile free     # prints your user: you're connected
```

**5. A free Open Charge Map API key** (for the public charger map): sign in at
[openchargemap.org](https://openchargemap.org/site/develop/api), open "My Apps" and register an app. `deploy.sh` asks
for the key once and stores it as a Databricks secret (`green_divide/ocm_api_key`), never in a file.

### What's a bundle, and what does deploy.sh do?

A **Databricks Asset Bundle** is a folder of code plus YAML (`databricks.yml`, `resources/`) that describes jobs, apps
and their settings; `databricks bundle deploy` creates them all in your workspace in one go. `deploy.sh` wraps the steps:

1. Checks the CLI and your login.
2. Stores the Open Charge Map key as a secret (asks once).
3. `databricks bundle validate` and `databricks bundle deploy`: uploads the notebooks and app, creates the three jobs and the app (about 35 s).
4. On Free Edition: downloads the policy documents on your laptop and uploads them (about 1 min).
5. `databricks bundle run green_divide_setup`: the setup job downloads every public source and builds the tables, both Genie agents and the skills (about 9 min on Free Edition).
6. `databricks bundle run green_divide_app`: starts the app (about 2 min).
7. Prints the app URL and both Genie agent links.

### Requirements on the workspace side

- Unity Catalog, serverless jobs, a SQL warehouse, Databricks Apps and Genie. Free Edition has all of them.
- An existing catalog where you can create schemas (`--catalog`; Free Edition's is `workspace`, the default for `--target free`). The bundle doesn't create catalogs.
- A chat model serving endpoint for `ai_query` and the Decision Room. The default is `databricks-claude-sonnet-4-5`
  (Free Edition: `databricks-qwen3-next-80b-a3b-instruct`). See yours with `databricks serving-endpoints list`; override
  with `--var llm_endpoint=... --var app_llm_endpoint=...`.

## Quickstart (one command)

```bash
git clone <this repo> && cd adelaide-green-divide
./deploy.sh --catalog <your_catalog> [--profile <cli profile>]
```

The script checks the CLI, stores the OCM key, deploys the bundle, runs the setup job (about 10 minutes; 7.4 min in our test) and
starts the app. It prints the app URL and both Genie agent links. Useful options:

- `--schema-prefix gd_`: use `gd_bronze` / `gd_silver` / `gd_gold`, to share a catalog safely.
- `--target dev`: development mode (`[dev you]` prefixes, schedules paused).
- `--app-name ...`: app names are unique per workspace.
- `--warehouse-id ...`: by default the bundle looks up the warehouse named "Serverless Starter Warehouse".

### The same thing by hand

```bash
databricks secrets create-scope green_divide
databricks secrets put-secret green_divide ocm_api_key
databricks bundle deploy --var catalog=<your_catalog>
databricks bundle run green_divide_setup --var catalog=<your_catalog>
databricks bundle run green_divide_app --var catalog=<your_catalog>
```

## Try it at home on Free Edition

[Databricks Free Edition](https://www.databricks.com/learn/free-edition) is free for personal use. We ran this repo end
to end on a fresh Free Edition workspace on 2 November 2026. Everything works: the pipeline, both Genie agents, the map,
the live grid feed, the weekly car-price check and the Decision Room.

**You need:** a Free Edition account, the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html),
Python 3.9+ and a free [Open Charge Map API key](https://openchargemap.org/site/develop/api) (sign in, then "My Apps" >
register an app).

```bash
git clone <this repo> && cd adelaide-green-divide
databricks auth login --host <your Free Edition URL> --profile free   # copy the URL from your browser
./deploy.sh --target free --profile free                              # asks for the Open Charge Map key once
```

What happens, with the times from our run:

| Step | Time |
|---|---|
| Deploy the bundle (jobs, app) | about 35 s |
| Your laptop downloads the policy documents (about 15 MB) and uploads them | about 1 min |
| Setup job: downloads every data source in the workspace, builds bronze/silver/gold, both Genie agents and the skills (13 tasks, at most 3 at once) | about 9 min |
| Start the app | about 2 min |

The script prints the app URL and both Genie agent links. Open the app, then the Decision Room tab.

What's different on Free Edition:

- **Model.** Free Edition serves no Claude endpoints, so the `free` target uses `databricks-qwen3-next-80b-a3b-instruct`
  for the Decision Room and the car-price check. It was the most faithful of the Free Edition models we tried (it kept the
  answer format and quoted the policy documents word for word), but it makes more slips than Claude: in our test it once
  described the share of homes near a fast charger the wrong way round. Treat its answers as a draft and check the agent
  details (click a node). Any chat endpoint works: `--var app_llm_endpoint=... --var llm_endpoint=...`.
- **Internet.** Free Edition limits outbound internet to a set of trusted domains. In our test its compute reached every
  data source (ABS, data.gov.au, CER, data.sa.gov.au, Open Charge Map, AIP, AEMO NEMWeb, the car brand sites and
  treasury.gov.au) but not dcceew.gov.au, aer.gov.au or energy.gov.au, which host most of the policy documents. That's why
  `deploy.sh` downloads those on your laptop. If the first job task (`check_sources`) says your workspace can't reach a
  source, run `./deploy.sh --target free --profile free --source-mode volume`: your laptop then downloads everything
  (about 50 MB, 8 to 10 minutes, mostly AEMO grid files) and uploads it.
- **Schedules start paused.** To keep the data fresh, unpause the weekly and grid jobs on the Jobs page. The grid job
  takes about 9 minutes on its first run (it catches up on recent AEMO files) and a few minutes after that.
- **Apps stop after 24 hours.** Restart from Compute > Apps. Free Edition allows 3 apps.
- **One small SQL warehouse.** The map's first load takes a few seconds while the warehouse starts.
- **Not on Free Edition:** the optional Genie One + Google Drive step.
- **When ABS is down** (it had maintenance on the day we tested), the 2021 Census and SEIFA come from the extract in
  [data/snapshots](data/snapshots/README.md) and the job carries on; the log says "ABS unavailable, using the 2021 Census
  snapshot committed in the repo". If another publisher's site is down, `download_sources` stops with "the publisher's
  site is down": re-run the setup job later, nothing else needs fixing.
- Two SA Government policy pages (energymining.sa.gov.au) block scripts everywhere. To include them, save them as PDFs
  into `raw_sources_policy/policy_docs/` with the names `deploy.sh` prints, and run it again.

## Car prices: checked weekly, never typed in

`05_crawl_vehicle_offers` reads every enabled page in [`data/vehicle_sources.csv`](data/vehicle_sources.csv) (12
brands). It uses an honest user agent, obeys robots.txt, waits 2 s between requests and follows at most 10
same-site offer links. `ai_query` lists every car price on the page as JSON. **A price is accepted only if it
appears word for word in the page text.** Every attempt goes to `bronze.vehicle_offers_history` with the reason.

`gold.vehicle_cost_comparison` uses the cheapest current accepted drive-away offer for each car in
[`data/vehicle_models.csv`](data/vehicle_models.csv). If there isn't one, it uses the **fallback that never expires**:
manufacturer list price + SA stamp duty + first-year rego and CTP. The `price_basis` column says which was used, for
example "dealer offer, checked 2026-11-02" or "list price + SA on-road (offer expired or unreadable)". The app and
the Genie agent quote it.

To add a brand, add a row to `vehicle_sources.csv`. To add a car to the comparison, add a row to `vehicle_models.csv`
with its list price, energy use and sources. Sites that block scripts (HTTP 403 or robots.txt), or that render
prices with JavaScript, are kept with `enabled=false` and the reason. We don't work around them.

## Decision Room tab

![The Decision Room mid-run: Lead has planned, Data, Policy and Impact work in parallel, then Writer answers](docs/images/decision-room-running.png)

A small agent team in the app: Lead (plans), Data (asks the Genie agent), Policy (quotes only from
`gold.policy_facts`), Impact (fixed SQL on the metric view) and Writer. Every quote in `policy_facts` was checked word
for word against the document text by `06_policy_docs`. See [policy_docs/INDEX.md](policy_docs/INDEX.md) for the
documents. Two SA Government pages block scripts; save them as PDFs to include their quotes. The recorded replays in
`src/app/replays/` show `your_catalog` in place of the original catalog name.

## Genie One + Google Drive (optional)

1. Download the documents in [policy_docs/INDEX.md](policy_docs/INDEX.md) into a Google Drive folder named "Green Divide - EV and Solar Policy" (or set `--var policy_folder=...`).
2. In Genie One, connect Google Drive.
3. Ask, for example, *"Why are EVs so rare in the outer north, and what does national policy say about it?"* The `answer-with-policy` skill gets the numbers from the Genie agent and the policy from Drive.

## Caveats (read before quoting a number)

- **Denominators are Census homes (2021 until the 2026 Census is published).** CER and BITRE counts run to 2026, so growth estates exceed 100% solar and are flagged `solar_estimate_unreliable`. Solar share is an upper-bound estimate (CER counts replacements and upgrades too).
- **`fleet_skew`.** BITRE counts cars at the registered owner's postcode, so dealer, rental and business EVs inflate postcodes 5000, 5031 and 5094. Rankings exclude these (`household_rates_reliable`).
- **Open Charge Map is community data and incomplete.** Charger distances are upper bounds and coverage is a lower bound.
- **AEMO data covers the whole SA region**, never a suburb. Prices are wholesale $/MWh, not household tariffs.
- **Car prices are dated.** Always quote `price_basis` and `price_checked_date`.
- **ATO income counts individuals who lodged a tax return**, not households, and leaves out people who don't lodge. The ATO doesn't publish postcodes with 200 lodgments or fewer (`ato_income_available = false`, never filled in). Growth since 2013-14 is in nominal dollars. Census `median_income` (Census year in `census_year`) is per household.
- Fuel spend per suburb is an estimate: ABS SMVU 2020 averages (11,100 km/yr at 11.1 L/100 km) × the latest Adelaide pump price.

## When the 2026 Census arrives (due June 2027)

ABS plans to publish the first 2026 Census results in June 2027. You don't need to change any code:

- **What happens by itself.** With `census_year=latest` (the default), the next setup or monthly run finds the newest
  postal-area DataPack on the ABS DataPacks page and loads it. It also uses the ASGS boundary edition for that year if ABS
  publishes it, and the newest SEIFA that isn't newer than the Census. `abs_release.json` in the volume, the `census_year`
  and `seifa_year` columns of `gold.suburb_profile`, the app footer and the Genie instructions all show the years loaded.
- **SEIFA comes later.** SEIFA 2021 followed its Census by about a year, so for a while you'll have 2026 Census counts with
  SEIFA 2021 groupings. `years_mismatch = true` flags it, the app footer says so, and the Genie agent is told to say so too
  (or to use `ato_income_quintile` instead).
- **If ABS changed the tables.** Before loading, the pipeline checks that tables G02, G34, G37 and G62 and every column it
  uses are still there. If not, it stops with `Census 2026 table layout changed: ...` and loads nothing. Either pin the
  old release (`--var census_year=2021`, or `--census-year 2021` for `scripts/fetch_sources.py`) or update the column map
  (`CENSUS_COLUMNS` in `src/notebooks/sources.py` and the census select in `01_ingest_medallion`).
- **What to check by hand.** Compare a few postcodes with ABS QuickStats, check that each postcode still lands in the
  right region (regions are matched by ABS SA4 name), and expect some growth-estate flags to clear, because the home
  counts catch up with new building.
- **The repo snapshot stays 2021.** If ABS is down, the pipeline falls back to the 2021 snapshot in `data/snapshots`
  and says so in the run log and in the `_source` lineage column, even if you asked for a newer year.

## Cost and runtime

The first setup run takes about 10 minutes of serverless job compute (12 tasks, at most 3 at once). The weekly job takes about 5 minutes, and
the daily grid job a few minutes. If you switch the grid feed to every 15 minutes, that's the biggest ongoing cost:
leave it daily unless you're demoing. The app runs until stopped (`databricks apps stop <app_name>`). Genie and
`ai_query` are billed per use.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `check_sources` fails "can't reach …" | The workspace restricts internet access: use `--source-mode volume` (your laptop downloads and uploads everything). If ABS is down, the check only warns and the Census/SEIFA snapshot is used; any other site down: re-run later |
| `Missing secret green_divide/ocm_api_key` | `databricks secrets put-secret green_divide ocm_api_key`, or re-run `./deploy.sh` |
| Warehouse lookup fails | `--warehouse-id <id>` (`databricks warehouses list`) |
| App shows no data | The app's service principal needs `USE CATALOG` on your catalog. `21_grant_app` tries, and prints the GRANT to ask your catalog owner for if it can't |
| `ai_query` errors | `--var llm_endpoint=<endpoint>` (`databricks serving-endpoints list`) |
| Policy quotes skipped | See "The two pages that block scripts" in `policy_docs/INDEX.md` |
| App name taken | `--app-name <unique-name>` |

## Clean up

```bash
databricks bundle destroy --var catalog=<your_catalog> [-t <target>] --auto-approve
```

Then drop the data (the bundle doesn't own the schemas) and the Genie agents:

```sql
DROP SCHEMA <your_catalog>.gold CASCADE;    -- and silver, bronze (with your prefix if you used one)
```

Delete the two "Adelaide Green Divide" Genie agents from the Genie page, and the skills from
`/Workspace/Users/<you>/.assistant/skills`.

## Repo layout

```
databricks.yml, resources/      bundle: variables, targets (prod, dev, free), jobs, app
deploy.sh                       one-command deploy
scripts/fetch_sources.py        laptop download (policy documents on Free Edition; everything in volume mode)
data/                           seed CSVs: car brand pages, car models (list price, energy use)
data/snapshots/                 2021 Census + SEIFA extract for South Australia, used only if ABS is down
src/notebooks/                  pipeline notebooks; sources.py = every download; genie_agents.py = agent config
src/app/                        FastAPI + MapLibre app, Decision Room (room.py)
skills/                         Genie Code / Genie One skills (templated)
policy_docs/INDEX.md            policy document links (documents not included)
```

Licence: Apache-2.0 for the code. Data stays under each publisher's terms ([DATA_SOURCES.md](DATA_SOURCES.md)).

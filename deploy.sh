#!/usr/bin/env bash
# Deploy Adelaide Green Divide end to end: secret, bundle, setup job (about 10 min), app.
#
#   ./deploy.sh --catalog <catalog> [--profile <cli profile>] [--target prod|dev|free] [--schema-prefix gd_]
#               [--app-name green-divide-geo] [--warehouse-id <id>] [--secret-scope green_divide]
#               [--source-mode download|volume] [--sources-dir <folder already downloaded by fetch_sources.py>] [--skip-setup]
#   Free Edition:  ./deploy.sh --target free --profile <profile>   (catalog defaults to "workspace"; the workspace downloads
#                  the data, this laptop downloads only the policy documents. Add --source-mode volume if your workspace
#                  can't reach a source: this laptop then downloads everything with scripts/fetch_sources.py and uploads it)
set -euo pipefail

CATALOG="" PROFILE="" TARGET="prod" PREFIX="" APP_NAME="" WAREHOUSE_ID="" SCOPE="green_divide" SKIP_SETUP=0 EXTRA_VARS=() SOURCE_MODE="" SOURCES_DIR=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --catalog) CATALOG="$2"; shift 2 ;;
    --profile|-p) PROFILE="$2"; shift 2 ;;
    --target|-t) TARGET="$2"; shift 2 ;;
    --schema-prefix) PREFIX="$2"; shift 2 ;;
    --app-name) APP_NAME="$2"; shift 2 ;;
    --warehouse-id) WAREHOUSE_ID="$2"; shift 2 ;;
    --secret-scope) SCOPE="$2"; shift 2 ;;
    --var) EXTRA_VARS+=(--var "$2"); shift 2 ;;
    --source-mode) SOURCE_MODE="$2"; shift 2 ;;
    --sources-dir) SOURCES_DIR="$2"; shift 2 ;;
    --skip-setup) SKIP_SETUP=1; shift ;;
    -h|--help) sed -n '2,8p' "$0"; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
done
if [[ "$TARGET" == "free" ]]; then CATALOG="${CATALOG:-workspace}"; fi
SOURCE_MODE="${SOURCE_MODE:-download}"
[[ -n "$CATALOG" ]] || { echo "Usage: ./deploy.sh --catalog <existing catalog> [--profile <profile>]" >&2; exit 2; }

say() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
P=(); [[ -n "$PROFILE" ]] && P=(--profile "$PROFILE")
VARS=(--var "catalog=$CATALOG" --var "schema_prefix=$PREFIX" --var "secret_scope=$SCOPE" --var "source_mode=$SOURCE_MODE")
[[ -n "$APP_NAME" ]] && VARS+=(--var "app_name=$APP_NAME")
[[ -n "$WAREHOUSE_ID" ]] && VARS+=(--var "warehouse_id=$WAREHOUSE_ID")
VARS+=("${EXTRA_VARS[@]+"${EXTRA_VARS[@]}"}")
cd "$(dirname "$0")"

say "Checking the Databricks CLI"
command -v databricks >/dev/null || { echo "Install the Databricks CLI: https://docs.databricks.com/dev-tools/cli/install.html" >&2; exit 1; }
databricks --version
databricks bundle --help >/dev/null 2>&1 || { echo "This CLI has no 'bundle' command; upgrade the Databricks CLI." >&2; exit 1; }
ME=$(databricks current-user me "${P[@]+"${P[@]}"}" -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["userName"])') \
  || { echo "Not logged in. Run: databricks auth login ${PROFILE:+--profile $PROFILE}" >&2; exit 1; }
echo "Logged in as $ME"

if [[ "$SOURCE_MODE" == "download" ]]; then
say "Open Charge Map API key (secret $SCOPE/ocm_api_key)"
if databricks secrets list-secrets "$SCOPE" "${P[@]+"${P[@]}"}" -o json 2>/dev/null | grep -q '"ocm_api_key"'; then
  echo "Found."
else
  echo "A free key comes from https://openchargemap.org/site/develop/api (sign in, then 'My Apps' > register an app)."
  read -r -s -p "Paste your Open Charge Map API key: " OCM_KEY; echo
  [[ -n "$OCM_KEY" ]] || { echo "No key given." >&2; exit 1; }
  databricks secrets create-scope "$SCOPE" "${P[@]+"${P[@]}"}" 2>/dev/null || true
  printf '%s' "$OCM_KEY" | databricks secrets put-secret "$SCOPE" ocm_api_key "${P[@]+"${P[@]}"}"
  echo "Stored."
fi
fi

say "Validating and deploying the bundle (target: $TARGET)"
databricks bundle validate -t "$TARGET" "${VARS[@]}" "${P[@]+"${P[@]}"}" >/dev/null
databricks bundle deploy -t "$TARGET" "${VARS[@]}" "${P[@]+"${P[@]}"}"

if [[ "$SOURCE_MODE" == "volume" && $SKIP_SETUP -eq 0 ]]; then
  say "Volume mode: downloading the public sources on this machine, then uploading to /Volumes/$CATALOG/${PREFIX}bronze/raw_sources"
  for s in bronze silver gold; do databricks schemas create "${PREFIX}$s" "$CATALOG" "${P[@]+"${P[@]}"}" >/dev/null 2>&1 || true; done
  databricks volumes create "$CATALOG" "${PREFIX}bronze" raw_sources MANAGED "${P[@]+"${P[@]}"}" >/dev/null 2>&1 || true
  if [[ -n "$SOURCES_DIR" ]]; then
    databricks fs cp -r --overwrite "$SOURCES_DIR" "dbfs:/Volumes/$CATALOG/${PREFIX}bronze/raw_sources" "${P[@]+"${P[@]}"}" >/dev/null
    echo "Uploaded $SOURCES_DIR"
  else
    if [[ -z "${OCM_API_KEY:-}" ]]; then
      echo "A free Open Charge Map key comes from https://openchargemap.org/site/develop/api."
      read -r -s -p "Paste your Open Charge Map API key: " OCM_API_KEY; echo; export OCM_API_KEY
    fi
    python3 -I scripts/fetch_sources.py --catalog "$CATALOG" --schema-prefix "$PREFIX" --upload ${PROFILE:+--profile "$PROFILE"}
  fi
fi

if [[ "$TARGET" == "free" && "$SOURCE_MODE" == "download" && $SKIP_SETUP -eq 0 ]]; then
  # Free Edition compute reaches the data sources but not every policy site (dcceew.gov.au, aer.gov.au and energy.gov.au
  # time out), so this laptop downloads just the policy documents (about 15 MB) and uploads them. 06_policy_docs keeps them.
  say "Free Edition: downloading the policy documents on this machine and uploading them to the volume"
  for s in bronze silver gold; do databricks schemas create "${PREFIX}$s" "$CATALOG" "${P[@]+"${P[@]}"}" >/dev/null 2>&1 || true; done
  databricks volumes create "$CATALOG" "${PREFIX}bronze" raw_sources MANAGED "${P[@]+"${P[@]}"}" >/dev/null 2>&1 || true
  # Kept in raw_sources_policy/ (git-ignored): PDFs you save there by hand are uploaded on the next run.
  python3 -I scripts/fetch_sources.py --catalog "$CATALOG" --schema-prefix "$PREFIX" --only policy --out raw_sources_policy --upload ${PROFILE:+--profile "$PROFILE"}
fi

if [[ $SKIP_SETUP -eq 0 ]]; then
  say "Running the setup job: downloads every source and builds all tables, both Genie agents and the skills (about 10 min)"
  databricks bundle run green_divide_setup -t "$TARGET" "${VARS[@]}" "${P[@]+"${P[@]}"}"
fi

say "Starting the app"
databricks bundle run green_divide_app -t "$TARGET" "${VARS[@]}" "${P[@]+"${P[@]}"}"

say "Done"
SUMMARY=$(databricks bundle summary -t "$TARGET" "${VARS[@]}" "${P[@]+"${P[@]}"}" -o json)
APP=$(printf '%s' "$SUMMARY" | python3 -c 'import json,sys; print(json.load(sys.stdin)["resources"]["apps"]["green_divide_app"]["name"])')
# The summary has no host when the CLI profile supplies it, so fall back to the profile's own details.
HOST=$(printf '%s' "$SUMMARY" | python3 -c 'import json,sys; print(json.load(sys.stdin)["workspace"].get("host","").rstrip("/"))')
[[ -n "$HOST" ]] || HOST=$(databricks auth describe "${P[@]+"${P[@]}"}" -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["details"]["host"].rstrip("/"))' || true)
APP_URL=$(databricks apps get "$APP" "${P[@]+"${P[@]}"}" -o json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("url",""))')
echo "App:        $APP_URL"
GENIE_JSON=$(databricks api get "/api/2.0/genie/spaces?page_size=100" "${P[@]+"${P[@]}"}" -o json 2>/dev/null || true)
printf '%s' "$GENIE_JSON" | python3 -c '
import json, sys
host = sys.argv[1]
raw = sys.stdin.read().strip()
found = False
try:
    for s in json.loads(raw).get("spaces", []) if raw else []:
        if "Adelaide Green Divide" in s.get("title", ""):
            print("Genie:      %s: %s/genie/rooms/%s" % (s["title"], host, s["space_id"]))
            found = True
except ValueError:
    pass
if not found:
    print("Genie:      (could not list the agents here) open %s/genie and look for \"Adelaide Green Divide\"" % host)
' "$HOST" || true
echo "Genie One:  $HOST/one"
echo "Skills:     installed in /Workspace/Users/$ME/.assistant/skills (unless --var skills_dest=... was given)"

# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - create or update the two Genie agents
# MAGIC * **Adelaide Green Divide**: business context (definitions, reliability rules, facts-only rule, example SQL). Config in `genie_agents.py`.
# MAGIC * **Adelaide Green Divide (raw tables, no business context)**: the same data with no guidance, the "before" in the demo.
# MAGIC
# MAGIC Idempotent: finds each agent by title and updates it, or creates it. Writes the agent ids to `gold.app_config`,
# MAGIC which the app reads for its "Open the Genie agent" links.

# COMMAND ----------
import json

from databricks.sdk import WorkspaceClient
from genie_agents import BUSINESS_DESCRIPTION, RAW_DESCRIPTION, business_agent, raw_agent
from sources import read_abs_release

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema_prefix", "")
dbutils.widgets.text("warehouse_id", "")
dbutils.widgets.text("title_prefix", "")
dbutils.widgets.text("parent_path", "")
CATALOG = dbutils.widgets.get("catalog").strip()
PREFIX = dbutils.widgets.get("schema_prefix").strip()
WAREHOUSE_ID = dbutils.widgets.get("warehouse_id").strip()
TITLE_PREFIX = dbutils.widgets.get("title_prefix")
PARENT = dbutils.widgets.get("parent_path").strip()
if not (CATALOG and WAREHOUSE_ID):
    raise ValueError("Set the 'catalog' and 'warehouse_id' parameters.")
GOLD = f"`{CATALOG}`.`{PREFIX}gold`"
# Census, SEIFA and ASGS years the pipeline loaded, quoted in the agent instructions.
ABS = read_abs_release(f"/Volumes/{CATALOG}/{PREFIX}bronze/raw_sources")
print("ABS release:", ABS)

w = WorkspaceClient()
if not PARENT:
    PARENT = f"/Workspace/Users/{w.current_user.me().user_name}/adelaide_green_divide"
w.workspace.mkdirs(PARENT)


def list_spaces():
    spaces, token = [], None
    while True:
        resp = w.api_client.do("GET", "/api/2.0/genie/spaces", query={"page_size": 100, **({"page_token": token} if token else {})})
        spaces += resp.get("spaces", [])
        token = resp.get("next_page_token")
        if not token:
            return spaces


def upsert(title, description, serialized):
    existing = [s for s in list_spaces() if s.get("title") == title]
    body = {"title": title, "description": description, "serialized_space": json.dumps(serialized), "warehouse_id": WAREHOUSE_ID}
    if existing:
        space_id = existing[0]["space_id"]
        w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{space_id}", body=body)
        print(f"updated  {title}: {space_id}")
    else:
        space_id = w.api_client.do("POST", "/api/2.0/genie/spaces", body={**body, "parent_path": PARENT})["space_id"]
        print(f"created  {title}: {space_id}")
    return space_id


business_id = upsert(f"{TITLE_PREFIX}Adelaide Green Divide", BUSINESS_DESCRIPTION, business_agent(CATALOG, PREFIX, ABS))
raw_id = upsert(f"{TITLE_PREFIX}Adelaide Green Divide (raw tables, no business context)", RAW_DESCRIPTION, raw_agent(CATALOG, PREFIX))

# COMMAND ----------
spark.createDataFrame([("genie_agent_space_id", business_id), ("genie_raw_agent_space_id", raw_id)], "key string, value string") \
    .write.mode("overwrite").saveAsTable(f"{GOLD}.app_config")
spark.sql(f"COMMENT ON TABLE {GOLD}.app_config IS 'Ids of deployed resources, written by the setup job (20_create_agents) and read by the app.'")
dbutils.jobs.taskValues.set(key="genie_agent_space_id", value=business_id)
dbutils.jobs.taskValues.set(key="genie_raw_agent_space_id", value=raw_id)
host = w.config.host.rstrip("/")
print(f"Genie agent:     {host}/genie/rooms/{business_id}")
print(f"Raw-tables agent: {host}/genie/rooms/{raw_id}")
